package scala.meta.internal.metals.mcp

import java.nio.file.Path
import java.util.Arrays
import java.util.function.BiFunction
import java.util.{List => JList}
import java.util.{Map => JMap}

import scala.concurrent.ExecutionContext
import scala.concurrent.Future
import scala.reflect.ClassTag
import scala.util.Try
import scala.util.control.NonFatal

import scala.meta.internal.bsp.BuildChange
import scala.meta.internal.metals.Cancelable
import scala.meta.internal.metals.MetalsEnrichments._
import scala.meta.internal.metals.MutableCancelable
import scala.meta.internal.metals.ScalaVersions
import scala.meta.internal.metals.mcp.McpPrinter._
import scala.meta.internal.metals.mcp.SymbolType
import scala.meta.internal.mtags.CoursierComplete
import scala.meta.io.AbsolutePath

import ch.epfl.scala.bsp4j.BuildTargetIdentifier
import ch.epfl.scala.bsp4j.StatusCode
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ArrayNode
import com.fasterxml.jackson.databind.node.ObjectNode
import io.modelcontextprotocol.json.jackson2.JacksonMcpJsonMapper
import io.modelcontextprotocol.server.McpAsyncServerExchange
import io.modelcontextprotocol.server.McpServerFeatures.AsyncToolSpecification
import io.modelcontextprotocol.spec.McpSchema.CallToolRequest
import io.modelcontextprotocol.spec.McpSchema.CallToolResult
import io.modelcontextprotocol.spec.McpSchema.Content
import io.modelcontextprotocol.spec.McpSchema.TextContent
import io.modelcontextprotocol.spec.McpSchema.Tool
import org.eclipse.lsp4j.ApplyWorkspaceEditParams
import org.eclipse.lsp4j.WorkspaceEdit
import reactor.core.publisher.Mono

/**
 * Shared trait for MCP server implementations.
 * Contains all tool creation methods and helpers that are common
 * between HTTP and stdio transport implementations.
 */
trait MetalsMcpTools extends Cancelable {

  protected def defaultToolContext: McpToolContext
  protected def clientName: String
  protected def projectName: String
  protected implicit def ec: ExecutionContext

  // Shared mutable state
  protected val cancelable = new MutableCancelable()

  // Shared fields - lazy because clientName is provided by subclass constructor
  protected lazy val client: Client =
    Client.allClients.find(_.names.contains(clientName)).getOrElse(NoClient)

  protected val objectMapper = new ObjectMapper()

  protected val jsonMapper = new JacksonMcpJsonMapper(objectMapper)

  protected def createContent(text: String): JList[Content] = {
    Arrays.asList(new TextContent(text))
  }

  protected def requiresWorktreeArgument: Boolean = false

  protected def resolveToolContext(
      arguments: JMap[String, Object]
  ): Future[BorrowedMcpToolContext] = {
    val _ = arguments
    Future.successful(BorrowedMcpToolContext(defaultToolContext, () => ()))
  }

  protected def inputSchema(schema: String): String =
    if (!requiresWorktreeArgument) schema
    else {
      val root = objectMapper.readTree(schema) match {
        case value: ObjectNode => value.deepCopy()
        case _ => objectMapper.createObjectNode()
      }
      val properties = Option(root.get("properties")) match {
        case Some(value: ObjectNode) => value.deepCopy()
        case _ => objectMapper.createObjectNode()
      }
      val worktree = objectMapper.createObjectNode()
      worktree.put("type", "string")
      worktree.put(
        "description",
        "Absolute path to the worktree root containing the Scala project to use for this request.",
      )
      properties.set("worktree", worktree)
      root.set("properties", properties)

      val required = Option(root.get("required")) match {
        case Some(value: ArrayNode) => value.deepCopy()
        case _ => objectMapper.createArrayNode()
      }
      val containsWorktree =
        (0 until required.size()).exists(index =>
          required.get(index).asText() == "worktree"
        )
      if (!containsWorktree) {
        required.add("worktree")
      }
      root.set("required", required)
      objectMapper.writeValueAsString(root)
    }

  // Abstract - each transport implements differently
  def run(): Unit

  // Default implementation - can be overridden for additional cleanup
  override def cancel(): Unit = cancelable.cancel()

  // Tool creation methods
  protected def importBuildTool(): AsyncToolSpecification = {
    val schema = """{"type": "object", "properties": { }}"""
    val tool = Tool
      .builder()
      .name("import-build")
      .description(
        "Import the build to IDE. Should be performed after any build changes, e.g. adding dependencies or any changes in build.sbt."
      )
      .inputSchema(jsonMapper, inputSchema(schema))
      .build()

    new AsyncToolSpecification(
      tool,
      withErrorHandling { (_, _, ctx) =>
        ctx.connectionProvider
          .slowConnectToBuildServer(forceImport = true)
          .map {
            case BuildChange.None =>
              CallToolResult
                .builder()
                .content(createContent("No changes detected"))
                .isError(false)
                .build()
            case BuildChange.Reconnected =>
              CallToolResult
                .builder()
                .content(createContent("Reconnected to build server"))
                .isError(false)
                .build()
            case BuildChange.Reloaded =>
              CallToolResult
                .builder()
                .content(createContent("Build reloaded"))
                .isError(false)
                .build()
            case BuildChange.Failed =>
              CallToolResult
                .builder()
                .content(createContent("Failed to reimport build."))
                .isError(true)
                .build()
            case BuildChange.Cancelled =>
              CallToolResult
                .builder()
                .content(createContent("Reimport cancelled by the user."))
                .isError(true)
                .build()
          }
          .toMono
      },
    )

  }

  protected def createCompileTool(): AsyncToolSpecification = {
    val schema = """{"type": "object", "properties": { }}"""
    val tool = Tool
      .builder()
      .name("compile-full")
      .description("Compile the whole Scala project")
      .inputSchema(jsonMapper, inputSchema(schema))
      .build()
    new AsyncToolSpecification(
      tool,
      withErrorHandling { (_, _, ctx) =>
        ctx.compilations
          .cascadeCompile(ctx.buildTargets.allBuildTargetIds)
          .map { _ =>
            val allDiagnostics = ctx.diagnostics.allDiagnostics
            val diagnosticsOutput = allDiagnostics.show(ctx.projectPath)
            val content =
              if (diagnosticsOutput.isEmpty) {
                "Compilation successful."
              } else if (allDiagnostics.hasErrors) {
                s"Compilation failed with errors:\n$diagnosticsOutput"
              } else {
                s"Compilation successful with warnings:\n$diagnosticsOutput"
              }
            CallToolResult
              .builder()
              .content(createContent(content))
              .isError(false)
              .build()
          }
          .toMono
      },
    )
  }

  protected def createFileCompileTool(): AsyncToolSpecification = {
    val schema =
      """|{
         |  "type": "object",
         |  "properties": {
         |    "fileInFocus": {
         |      "type": "string",
         |      "description": "The file to compile, if empty we will try to detect file in focus. Will return errors in the file focused file, if any. If no errors in the file, it will return errors in the module the file belongs to, if any."
         |    }
         |  }
         |}""".stripMargin
    val tool = Tool
      .builder()
      .name("compile-file")
      .description("Compile a chosen Scala file")
      .inputSchema(jsonMapper, inputSchema(schema))
      .build()
    new AsyncToolSpecification(
      tool,
      withErrorHandling { (_, arguments, ctx) =>
        val path = arguments.getFileInFocus(ctx)
        if (path.exists) {
          ctx.compilations
            .compileFile(path)
            .map {
              case c if c.getStatusCode == StatusCode.CANCELLED =>
                CallToolResult
                  .builder()
                  .content(
                    createContent(
                      "Compilation cancelled or incorrect file path"
                    )
                  )
                  .isError(true)
                  .build()
              case _ =>
                lazy val buildTarget = ctx.buildTargets.inverseSources(path)

                def inFileErrors = {
                  val fileDiagnostics = ctx.diagnostics.forFile(path)
                  val diagnosticsOutput = fileDiagnostics.show()
                  if (diagnosticsOutput.isEmpty) None
                  else {
                    val prefix = if (fileDiagnostics.hasErrors) {
                      "Found errors in"
                    } else {
                      "Found warnings in"
                    }
                    Some(s"$prefix $path:\n$diagnosticsOutput")
                  }
                }

                def inModuleErrors =
                  for {
                    bt <- buildTarget
                    diagnosticsOutput <- this.inModuleErrors(bt, ctx)
                  } yield {
                    val moduleDiagnostics =
                      ctx.diagnostics.allDiagnostics.filter { case (path, _) =>
                        ctx.buildTargets.inverseSources(path).contains(bt)
                      }
                    val issuesType = if (moduleDiagnostics.hasErrors) {
                      "errors"
                    } else {
                      "warnings"
                    }
                    s"No issues in the file, but found compile $issuesType in the module:\n$diagnosticsOutput"
                  }

                def inUpstreamModulesErrors =
                  for {
                    bt <- buildTarget
                    errors <- upstreamModulesErros(bt, "file", ctx)
                  } yield errors

                val content = inFileErrors
                  .orElse(inModuleErrors)
                  .orElse(inUpstreamModulesErrors)
                  .getOrElse("Compilation successful.")

                CallToolResult
                  .builder()
                  .content(createContent(content))
                  .isError(false)
                  .build()
            }
            .toMono
        } else {
          Future
            .successful(
              CallToolResult
                .builder()
                .content(createContent(s"Error: File not found: $path"))
                .isError(true)
                .build()
            )
            .toMono
        }
      },
    )
  }

  protected def createCompileModuleTool(): AsyncToolSpecification = {
    val schema =
      """|{
         |  "type": "object",
         |  "properties": {
         |    "module": {
         |      "type": "string",
         |      "description": "The module's (build target's) name to compile"
         |    }
         |  },
         |  "required": ["module"]
         |}""".stripMargin
    val tool = Tool
      .builder()
      .name("compile-module")
      .description("Compile a chosen Scala module")
      .inputSchema(jsonMapper, inputSchema(schema))
      .build()
    new AsyncToolSpecification(
      tool,
      withErrorHandling { (_, arguments, ctx) =>
        val module = arguments.getAs[String]("module")
        (ctx.buildTargets.allScala ++ ctx.buildTargets.allJava).find(
          _.displayName == module
        ) match {
          case Some(target) =>
            ctx.compilations
              .compileTarget(target.id)
              .map { compileResult =>
                if (compileResult.getStatusCode == StatusCode.CANCELLED) {
                  CallToolResult
                    .builder()
                    .content(createContent("Compilation cancelled"))
                    .isError(true)
                    .build()
                } else {
                  val result = inModuleErrors(target.id, ctx)
                    .map { diagnosticsOutput =>
                      val moduleDiagnostics =
                        ctx.diagnostics.allDiagnostics.filter {
                          case (path, _) =>
                            ctx.buildTargets
                              .inverseSources(path)
                              .contains(target.id)
                        }
                      val prefix = if (moduleDiagnostics.hasErrors) {
                        "Found errors in the module"
                      } else {
                        "Found warnings in the module"
                      }
                      s"$prefix:\n$diagnosticsOutput"
                    }
                    .orElse(upstreamModulesErros(target.id, "module", ctx))
                    .getOrElse("Compilation successful.")
                  CallToolResult
                    .builder()
                    .content(createContent(result))
                    .isError(false)
                    .build()
                }
              }
              .toMono
          case None =>
            Future
              .successful(
                CallToolResult
                  .builder()
                  .content(createContent(s"Error: Module not found: $module"))
                  .isError(true)
                  .build()
              )
              .toMono
        }
      },
    )
  }

  protected def inModuleErrors(
      buildTarget: BuildTargetIdentifier,
      ctx: McpToolContext,
  ): Option[String] = {
    val moduleDiagnostics =
      ctx.diagnostics.allDiagnostics.filter { case (path, _) =>
        ctx.buildTargets.inverseSources(path).contains(buildTarget)
      }

    if (
      moduleDiagnostics.nonEmpty && (moduleDiagnostics.hasErrors || moduleDiagnostics.hasWarnings)
    ) {
      Some(moduleDiagnostics.show(ctx.projectPath))
    } else None
  }

  protected def upstreamModulesErros(
      buildTarget: BuildTargetIdentifier,
      fileOrModule: String,
      ctx: McpToolContext,
  ): Option[String] = {
    val upstreamModules = ctx.diagnostics
      .upstreamTargetsWithCompilationErrors(buildTarget)
    if (upstreamModules.nonEmpty) {
      val modules = upstreamModules
        .flatMap(ctx.buildTargets.jvmTarget)
        .map(_.displayName)
        .mkString("\n", "\n", "")
      Some(
        s"Failed to compile the $fileOrModule, since there compile errors in upstream modules: $modules"
      )
    } else None
  }

  protected def createTestTool(): AsyncToolSpecification = {
    val schema =
      """|{
         |  "type": "object",
         |  "properties": {
         |    "testFile": {
         |      "type": "string",
         |      "description": "The file containing the test suite, if empty we will try to detect it"
         |    },
         |    "testClass": {
         |      "type": "string",
         |      "description": "Fully qualified name of the test class to run"
         |    },
         |    "testName": {
         |      "type": "string",
         |      "description": "Name of the specific test to run within the test class, if empty runs all tests in the class"
         |    },
         |    "verbose": {
         |      "type": "boolean",
         |      "description": "Print all output from the test suite, otherwise prints only errors and summary",
         |      "default": false
         |    }
         |  },
         |  "required": ["testClass"]
         |}""".stripMargin
    val tool = Tool
      .builder()
      .name("test")
      .description(
        """|Run Scala test suite. Execute specific test classes and individual test methods.
           |Supports verbose output and can run tests from any testing
           |framework (ScalaTest, MUnit, etc.)""".stripMargin
      )
      .inputSchema(jsonMapper, inputSchema(schema))
      .build()
    new AsyncToolSpecification(
      tool,
      withErrorHandling { (_, arguments, ctx) =>
        val testClass = arguments.getAs[String]("testClass")
        val optPath = arguments
          .getOptAs[String]("testFile")
          .map(path => AbsolutePath(Path.of(path))(ctx.projectPath))
        val testName = arguments.getOptAs[String]("testName")
        val printOnlyErrorsAndSummary = arguments
          .getOptAs[Boolean]("verbose")
          .getOrElse(false)
        val result = ctx.mcpTestRunner.runTests(
          testClass,
          optPath,
          testName,
          printOnlyErrorsAndSummary,
        )
        (result match {
          case Right(value) =>
            value.map(content =>
              CallToolResult
                .builder()
                .content(createContent(content))
                .isError(false)
                .build()
            )
          case Left(error) =>
            Future.successful(
              CallToolResult
                .builder()
                .content(createContent(s"Error: $error"))
                .isError(true)
                .build()
            )
        }).toMono
      },
    )
  }

  protected def createGlobSearchTool(): AsyncToolSpecification = {
    val schema = """
      {
        "type": "object",
        "properties": {
          "query": {
            "type": "string",
            "description": "Substring of the symbol to search for"
          },
          "fileInFocus": {
            "type": "string",
            "description": "The current file in focus for context, if empty we will try to detect it"
          }
        },
        "required": ["query"]
      }
    """
    val tool = Tool
      .builder()
      .name("glob-search")
      .description(
        """|Search for symbols using glob pattern. Find packages, classes, objects, methods, traits,
           |and other Scala symbols by partial name matching. Returns symbol locations
           |and signatures from the entire project workspace.
           |Use this if you encounter unknown API, for example proprietary libraries.""".stripMargin
      )
      .inputSchema(jsonMapper, inputSchema(schema))
      .build()
    new AsyncToolSpecification(
      tool,
      withErrorHandling { (_, arguments, ctx) =>
        val query = arguments.getAs[String]("query")
        val path = arguments.getFileInFocus(ctx)
        ctx.indexingPromise.future.flatMap { _ =>
          ctx.queryEngine
            .globSearch(query, Set.empty, path)
            .map(result =>
              CallToolResult
                .builder()
                .content(createContent(result.map(_.show).mkString("\n")))
                .isError(false)
                .build()
            )
        }.toMono
      },
    )
  }

  protected def createTypedGlobSearchTool(): AsyncToolSpecification = {
    val schema = """
      {
        "type": "object",
        "properties": {
          "query": {
            "type": "string",
            "description": "Substring of the symbol to search for"
          },
          "symbolType": {
            "type": "array",
            "items": {
              "type": "string",
              "enum": ["package", "class", "object", "function", "method", "trait"]
            },
            "description": "The type of symbol to search for"
          },
          "fileInFocus": {
            "type": "string",
            "description": "The current file in focus for context, if empty we will try to detect it"
          }
        },
        "required": ["query", "symbolType"]
      }
    """
    val tool = Tool
      .builder()
      .name("typed-glob-search")
      .description(
        """|Search for symbols by type using glob pattern. Filter symbol search results
           |by specific symbol types (package, class, object, function, method, trait).
           |More precise than glob-search when you know the symbol type you're looking for.
           |Use this if you encounter unknown API, for example proprietary libraries.""".stripMargin
      )
      .inputSchema(jsonMapper, inputSchema(schema))
      .build()
    new AsyncToolSpecification(
      tool,
      withErrorHandling { (_, arguments, ctx) =>
        val query = arguments.getAs[String]("query")
        val path = arguments.getFileInFocus(ctx)
        val symbolTypes = arguments.getAsList[String]("symbolType")

        val invalidSymbols =
          symbolTypes.filterNot(s => SymbolType.values.exists(_.name == s))
        if (invalidSymbols.nonEmpty) {
          val validTypes = SymbolType.values.map(_.name).mkString(", ")
          throw new InvalidSymbolTypeException(invalidSymbols.toSeq, validTypes)
        }

        val symbolTypesSet =
          symbolTypes.flatMap(s => SymbolType.values.find(_.name == s)).toSet

        ctx.indexingPromise.future.flatMap { _ =>
          ctx.queryEngine
            .globSearch(query, symbolTypesSet, path)
            .map(result =>
              CallToolResult
                .builder()
                .content(createContent(result.map(_.show).mkString("\n")))
                .isError(false)
                .build()
            )
        }.toMono
      },
    )
  }

  protected def createInspectTool(): AsyncToolSpecification = {
    val schema = """
      {
        "type": "object",
        "properties": {
          "fqcn": {
            "type": "string",
            "description": "Fully qualified name of the symbol to inspect"
          },
          "fileInFocus": {
            "type": "string",
            "description": "The current file in focus for context. If not provided, will use first available build target."
          },
          "module": {
            "type": "string",
            "description": "Explicit module (build target) name to use for context, e.g. 'core', 'services'. Takes precedence over fileInFocus."
          },
          "searchAllTargets": {
            "type": "boolean",
            "description": "If true, search all build targets and combine results. Useful for understanding cross-module visibility of project symbols.",
            "default": false
          }
        },
        "required": ["fqcn"]
      }
    """
    val tool = Tool
      .builder()
      .name("inspect")
      .description(
        """|Inspect a chosen Scala symbol.
           |For packages, objects and traits returns list of members.
           |For classes returns list of members and constructors.
           |For methods returns signatures of all overloaded methods.
           |
           |When no fileInFocus is provided, automatically uses the first available
           |build target. Use searchAllTargets=true for comprehensive cross-module inspection.
           |Use 'module' to explicitly specify which build target to use.""".stripMargin
      )
      .inputSchema(jsonMapper, inputSchema(schema))
      .build()
    new AsyncToolSpecification(
      tool,
      withErrorHandling { (_, arguments, ctx) =>
        val fqcn = arguments.getFqcn
        val pathOpt = arguments.getFileInFocusOpt(ctx)
        val moduleOpt = arguments.getOptNoEmptyString("module")
        val searchAllTargets = arguments
          .getOptAs[Boolean]("searchAllTargets")
          .getOrElse(false)
        ctx.indexingPromise.future.flatMap { _ =>
          ctx.queryEngine
            .inspect(fqcn, pathOpt, moduleOpt, searchAllTargets)
            .map(result =>
              CallToolResult
                .builder()
                .content(createContent(result.show))
                .isError(false)
                .build()
            )
        }.toMono
      },
    )
  }

  protected def createGetDocsTool(): AsyncToolSpecification = {
    val schema = """
      {
        "type": "object",
        "properties": {
          "fqcn": {
            "type": "string",
            "description": "Fully qualified name of the symbol to get documentation for"
          },
          "fileInFocus": {
            "type": "string",
            "description": "The current file in focus for context. If not provided, will use first available build target."
          },
          "module": {
            "type": "string",
            "description": "Explicit module (build target) name to use for context, e.g. 'core', 'services'. Takes precedence over fileInFocus."
          }
        },
        "required": ["fqcn"]
      }
    """
    val tool = Tool
      .builder()
      .name("get-docs")
      .description(
        """|Get documentation for a chosen Scala symbol. Retrieves ScalaDoc comments,
           |parameter descriptions, return types, and usage examples for classes, methods,
           |functions, and other symbols using their fully qualified name.
           |
           |When no fileInFocus is provided, automatically uses the first available
           |build target for context, making this tool usable from MCP clients
           |without editor integration.""".stripMargin
      )
      .inputSchema(jsonMapper, inputSchema(schema))
      .build()
    new AsyncToolSpecification(
      tool,
      withErrorHandling { (_, arguments, ctx) =>
        val fqcn = arguments.getFqcn
        val pathOpt = arguments.getFileInFocusOpt(ctx)
        val moduleOpt = arguments.getOptNoEmptyString("module")
        ctx.indexingPromise.future.map { _ =>
          ctx.queryEngine.getDocumentation(fqcn, pathOpt, moduleOpt) match {
            case Some(result) =>
              CallToolResult
                .builder()
                .content(createContent(result.show))
                .isError(false)
                .build()
            case None =>
              CallToolResult
                .builder()
                .content(createContent("Error: Symbol not found"))
                .isError(true)
                .build()
          }
        }.toMono
      },
    )
  }

  protected def createGetUsagesTool(): AsyncToolSpecification = {
    val schema = """
      {
        "type": "object",
        "properties": {
          "fqcn": {
            "type": "string",
            "description": "Fully qualified name of the symbol to get usages for"
          },
          "fileInFocus": {
            "type": "string",
            "description": "The current file in focus for context. If not provided, will use first available build target."
          },
          "module": {
            "type": "string",
            "description": "Explicit module (build target) name to use for context, e.g. 'core', 'services'. Takes precedence over fileInFocus."
          }
        },
        "required": ["fqcn"]
      }
    """
    val tool = Tool
      .builder()
      .name("get-usages")
      .description(
        """|Get usages for a chosen Scala symbol. Find all references and usages of classes,
           |methods, variables, and other symbols across the entire project. Returns precise
           |locations with file paths and line numbers for refactoring and code analysis.
           |
           |When no fileInFocus is provided, automatically uses the first available
           |build target for context, making this tool usable from MCP clients
           |without editor integration.""".stripMargin
      )
      .inputSchema(jsonMapper, inputSchema(schema))
      .build()
    new AsyncToolSpecification(
      tool,
      withErrorHandling { (_, arguments, ctx) =>
        val fqcn = arguments.getFqcn
        val pathOpt = arguments.getFileInFocusOpt(ctx)
        val moduleOpt = arguments.getOptNoEmptyString("module")
        ctx.indexingPromise.future.map { _ =>
          val result = ctx.queryEngine.getUsages(fqcn, pathOpt, moduleOpt)
          CallToolResult
            .builder()
            .content(createContent(result.show(ctx.projectPath)))
            .isError(false)
            .build()
        }.toMono
      },
    )
  }

  protected object FindDepKey {
    val version = "version"
    val name = "name"
    val organization = "organization"
  }

  protected def createFindDepTool(): AsyncToolSpecification = {
    val schema =
      """{
        |  "type": "object",
        |  "properties": {
        |    "organization": {
        |      "type": "string",
        |      "description": "Organization to search for or its prefix when name and version are not specified. for example 'org.scalamet'"
        |    },
        |    "name": {
        |      "type": "string",
        |      "description": "Dependency name to search for or its prefix when version is not specified, for example 'scalameta_2.13' or 'scalam'. Needs organization to be specified."
        |    },
        |    "version": {
        |      "type": "string",
        |      "description": "Version to search for or its prefix, for example '0.1.0' or '0.1'. Needs name and organization to be specified."
        |    },
        |    "fileInFocus": {
        |      "type": "string",
        |      "description": "The current file in focus for context, if empty we will try to detect it"
        |    }
        |  },
        |  "required": ["organization"]
        |}
        |""".stripMargin
    val tool = Tool
      .builder()
      .name("find-dep")
      .description(
        """|Find a dependency using coursier, optionally specify organization, name, and version.
           |It will try to return completions for the dependency string.
           |At a minimum you should specify the dependency organization. When only organization is
           |specified, it will return all organizations with the specified prefix. If name is additionally
           |specified, it will return all names with the specified prefix in the organization. If version is additionally
           |specified, it will return all versions with the specified prefix in the organization and name.
           |""".stripMargin
      )
      .inputSchema(jsonMapper, inputSchema(schema))
      .build()
    new AsyncToolSpecification(
      tool,
      withErrorHandling { (_, arguments, ctx) =>
        val org = arguments.getOptNoEmptyString(FindDepKey.organization)
        val name = arguments.getOptNoEmptyString(FindDepKey.name)
        val version = arguments.getOptNoEmptyString(FindDepKey.version)
        val scalaVersion = arguments.getFileInFocusOpt(ctx) match {
          case Some(path) => ctx.scalaVersionSelector.scalaVersionForPath(path)
          case None => ctx.scalaVersionSelector.fallbackScalaVersion()
        }
        val coursierComplete = new CoursierComplete(scalaVersion)
        val scalaBinaryVersion =
          ScalaVersions.scalaBinaryVersionFromFullVersion(scalaVersion)

        val potentialDepStrings = (org, name, version) match {
          case (Some(org), Some(name), Some(version)) =>
            val versionQuery = if (version.contains("latest")) "" else version
            List(
              FindDepKey.version -> s"$org:${name}_$scalaBinaryVersion:$versionQuery",
              FindDepKey.version -> s"$org:$name:$versionQuery",
            )
          case (Some(org), Some(name), None) =>
            List(
              FindDepKey.version -> s"$org:${name}_$scalaBinaryVersion:",
              FindDepKey.version -> s"$org:$name:",
              FindDepKey.name -> s"$org:$name",
            )
          case (Some(org), None, _) =>
            List(
              FindDepKey.name -> s"$org:",
              FindDepKey.organization -> s"$org",
            )
          case _ => List()
        }
        val completions = {
          for {
            (key, depString) <- potentialDepStrings.iterator
            completed = coursierComplete.complete(depString)
            if completed.nonEmpty
          } yield {
            if (key == FindDepKey.version)
              McpMessages.FindDep.versionMessage(completed.headOption)
            else
              McpMessages.FindDep.dependencyReturnMessage(
                key,
                completed.distinct,
              )

          }
        }.headOption
          .getOrElse(McpMessages.FindDep.noCompletionsFound)

        Future
          .successful(
            CallToolResult
              .builder()
              .content(createContent(completions))
              .isError(false)
              .build()
          )
          .toMono
      },
    )
  }

  protected def createListModulesTool(): AsyncToolSpecification = {
    val schema =
      """{
        |  "type": "object",
        |  "properties": { }
        |} 
        |""".stripMargin
    val tool = Tool
      .builder()
      .name("list-modules")
      .description(
        "Return the list of modules (build targets) available in the project."
      )
      .inputSchema(jsonMapper, inputSchema(schema))
      .build()
    new AsyncToolSpecification(
      tool,
      withErrorHandling { (_, _, ctx) =>
        Future {
          val modules =
            ctx.buildTargets.allBuildTargetIds.flatMap(
              ctx.buildTargets.jvmTarget(_).map(_.displayName)
            )
          CallToolResult
            .builder()
            .content(
              createContent(
                s"Available modules (build targets):${modules.map(module => s"\n- $module").mkString}"
              )
            )
            .isError(false)
            .build()
        }.toMono
      },
    )
  }

  protected def createFormatTool(): AsyncToolSpecification = {
    val schema =
      """|{
         |  "type": "object",
         |  "properties": {
         |    "fileInFocus": {
         |      "type": "string",
         |      "description": "The file to format, if empty we will try to detect file in focus"
         |    }
         |  }
         |}""".stripMargin
    val tool = Tool
      .builder()
      .name("format-file")
      .description("Format a Scala file and return the formatted text")
      .inputSchema(jsonMapper, inputSchema(schema))
      .build()
    new AsyncToolSpecification(
      tool,
      withErrorHandling { (_, arguments, ctx) =>
        val path = arguments.getFileInFocus(ctx)
        if (path.exists && path.isScalaFilename) {
          val cancelChecker = new org.eclipse.lsp4j.jsonrpc.CancelChecker {
            override def isCanceled(): Boolean = false
            override def checkCanceled(): Unit = ()
          }

          ctx.formattingProvider
            .formatForMcp(path, ctx.projectPath, cancelChecker)
            .flatMap {
              case Left(errorMessage) =>
                Future.successful(
                  CallToolResult
                    .builder()
                    .content(createContent(errorMessage))
                    .isError(true)
                    .build()
                )
              case Right(Nil) =>
                Future.successful(
                  CallToolResult
                    .builder()
                    .content(
                      createContent("File is already properly formatted.")
                    )
                    .isError(false)
                    .build()
                )
              case Right(formattedText) =>
                ctx.languageClient
                  .applyEdit(
                    new ApplyWorkspaceEditParams(
                      new WorkspaceEdit(
                        Map(
                          path.toURI.toString -> formattedText.asJava
                        ).asJava
                      )
                    )
                  )
                  .asScala
                  .map { response =>
                    if (response.isApplied()) {
                      CallToolResult
                        .builder()
                        .content(createContent(s"$path was formatted"))
                        .isError(false)
                        .build()
                    } else {
                      CallToolResult
                        .builder()
                        .content(
                          createContent(
                            s"Failed to format $path: ${Option(response.getFailureReason()).getOrElse("unknown error")}"
                          )
                        )
                        .isError(true)
                        .build()
                    }
                  }
            }
            .toMono
        } else {
          Future
            .successful(
              CallToolResult
                .builder()
                .content(
                  createContent(
                    s"Error: File not found or not a Scala file: $path"
                  )
                )
                .isError(true)
                .build()
            )
            .toMono
        }
      },
    )
  }

  protected def createGenerateScalafixRuleTool(): AsyncToolSpecification = {
    val schema =
      """{
        |  "type": "object",
        |  "properties": {
        |    "ruleImplementation": {
        |      "type": "string",
        |      "description": "The implementation of the scalafix rule to run, this should contain the actual scalafix rule implementation."
        |    },
        |    "description": {
        |      "type": "string",
        |      "description": "The description of the scalafix rule to run for later MCP invocations."
        |    },
        |    "targets": {
        |      "type": "array",
        |      "items": {
        |        "type": "string"
        |      },
        |      "description": "The targets to run the rule on, if empty will run on the last focused target"
        |    },
        |    "sampleCode": {
        |      "type": "string",
        |      "description": "Sample code that we are trying to match in the rule, if nothing was matched an error will be returned with the structure of this sample."
        |    },
        |    "fileToRunOn": {
        |      "type": "string",
        |      "description": "File to run it all, if empty will run on all files in given targets"
        |    }
        |  },
        |  "required": ["description", "ruleImplementation"]
        |} 
        |""".stripMargin
    val tool = Tool
      .builder()
      .name("generate-scalafix-rule")
      .description(
        """|Generate a scalafix rule and run it on the current project.
           |
           |Use this tool whenever you want to migrate a particular code pattern inside the entire codebase.
           |This might include fixing code smells, refactorings or migrating between versions of Scala or a particular library.
           |The generated rule will be created in .metals/rules directory and can be later invoked using the `run-scalafix-rule` tool.
           |When a rule with the same name already exists, it will be overwritten. This is useful if you want to update
           |the rule implementation.
           |""".stripMargin
      )
      .inputSchema(jsonMapper, inputSchema(schema))
      .build()
    new AsyncToolSpecification(
      tool,
      withErrorHandling { (_, arguments, ctx) =>
        import scala.meta._
        val ruleImplementation = arguments.getAs[String]("ruleImplementation")
        val description = arguments.getAs[String]("description")
        val sampleCode = arguments.getOptAs[String]("sampleCode")
        def helper = {
          sampleCode match {
            case Some(value) =>
              value.parse[Stat] match {
                case Parsed.Success(value) => value.structure
                case Parsed.Error(_, _, _) =>
                  "Provide a valid sample code to get a better error message"
              }
            case None => "Provide a sample code to get a better error message"
          }
        }
        def errorMessage(exception: String) = {
          s"Error: ${exception}\nSample code structure: ${helper}"
        }
        val runOn = arguments.getPathOpt("fileToRunOn", ctx)
        val modules =
          arguments
            .getOptAs[JList[String]]("targets")
            .map(_.asScala.toList)
            .getOrElse(Nil) match {
            case Nil =>
              val targetFile = runOn.orElse(ctx.focusedDocument())
              targetFile
                .flatMap(
                  ctx.buildTargets
                    .inverseSources(_)
                    .flatMap(ctx.buildTargets.scalaTarget(_))
                    .map(_.displayName)
                )
                .toList
            case targets => targets
          }
        val resultingFuture =
          ctx.scalafixLlmRuleProvider.runOnAllTargets(
            ruleImplementation,
            description,
            modules,
            runOn.toList,
          )
        resultingFuture.map {
          case Right(res) =>
            CallToolResult
              .builder()
              .content(
                createContent(
                  s"Created and ran Scalafix rule ${res.ruleName} successfully"
                )
              )
              .isError(false)
              .build()
          case Left(error) =>
            CallToolResult
              .builder()
              .content(createContent(errorMessage(error)))
              .isError(true)
              .build()
        }.toMono
      },
    )
  }

  protected def createRunScalafixRuleTool(): AsyncToolSpecification = {
    val schema =
      """{
        |  "type": "object",
        |  "properties": {
        |    "ruleName": {
        |      "type": "string",
        |      "description": "The name of the scalafix rule to run. Should be one of the rules from the list-scalafix-rules tool output."
        |    },
        |    "fileToRunOn": {
        |      "type": "string",
        |      "description": "File to run it all, if empty will run on all files"
        |    }
        |  },
        |  "required": ["ruleName"]
        |} 
        |""".stripMargin
    val tool = Tool
      .builder()
      .name("run-scalafix-rule")
      .description(
        "Run a specific previously existing Scalafix rule (from curated rules or previously created rules) on the focused file or all files"
      )
      .inputSchema(jsonMapper, inputSchema(schema))
      .build()
    new AsyncToolSpecification(
      tool,
      withErrorHandling { (_, arguments, ctx) =>
        val ruleName = arguments.getAs[String]("ruleName")
        val path = arguments.getPathOpt("fileToRunOn", ctx)
        val runResult = path match {
          case Some(path) =>
            ctx.scalafixLlmRuleProvider.runScalafixRule(ruleName, path)
          case None =>
            ctx.scalafixLlmRuleProvider.runScalafixRuleForAllTargets(ruleName)
        }
        runResult
          .map { _ =>
            CallToolResult
              .builder()
              .content(createContent("Scalafix rule run successfully"))
              .isError(false)
              .build()
          }
          .recover { case error =>
            CallToolResult
              .builder()
              .content(createContent(error.getMessage))
              .isError(true)
              .build()
          }
          .toMono
      },
    )
  }

  protected def createListScalafixRulesTool(): AsyncToolSpecification = {
    val schema =
      """{
        |  "type": "object",
        |  "properties": { }
        |} 
        |""".stripMargin
    val tool = Tool
      .builder()
      .name("list-scalafix-rules")
      .description(
        "List currently available scalafix rules from .metals/rules directory. They were previously created by the `run-scalafix-rule` tool."
      )
      .inputSchema(jsonMapper, inputSchema(schema))
      .build()
    new AsyncToolSpecification(
      tool,
      withErrorHandling { (_, _, ctx) =>
        Future {
          val allRules = ScalafixLlmRuleProvider.allRules(ctx.projectPath)
          val content =
            allRules.toList.sortBy(_._1).map { case (ruleName, description) =>
              s"- $ruleName: $description"
            }
          CallToolResult
            .builder()
            .content(
              createContent(
                s"Available scalafix rules:\n${content.mkString("\n")}"
              )
            )
            .isError(false)
            .build()
        }.toMono
      },
    )
  }

  private def createGetSourceTool(): AsyncToolSpecification = {
    val schema = """
      {
        "type": "object",
        "properties": {
          "fqcn": {
            "type": "string",
            "description": "Fully qualified name of the symbol to get source for"
          },
          "fileInFocus": {
            "type": "string",
            "description": "The current file in focus for context. If not provided, will use first available build target."
          },
          "module": {
            "type": "string",
            "description": "Explicit module (build target) name to use for context, e.g. 'core', 'services'. Takes precedence over fileInFocus."
          },
          "detailed": {
            "type": "boolean",
            "description": "If true, return the full original source (bodies, scaladoc, comments). If false (default), Scala bodies become ??? and Java method/constructor bodies become empty {}."
          }
        },
        "required": ["fqcn"]
      }
    """
    val tool = Tool
      .builder()
      .name("get-source")
      .description(
        """|Get the source file contents for a given Scala or Java symbol. Returns the full file
           |containing the symbol, allowing you to read the implementation.
           |Useful for understanding library code, inspecting dependencies, and code analysis.
           |
           |By default, method/val/var bodies are removed to reduce token usage:
           |for Scala, bodies are replaced with ???; for Java, method and
           |constructor bodies use empty blocks {}. Set detailed=true to receive the full original
           |source content.
           |
           |When no fileInFocus is provided, automatically uses the first available
           |build target for context.""".stripMargin
      )
      .inputSchema(jsonMapper, inputSchema(schema))
      .build()
    new AsyncToolSpecification(
      tool,
      withErrorHandling { (_, arguments, ctx) =>
        val fqcn = arguments.getFqcn
        val pathOpt = arguments.getFileInFocusOpt(ctx)
        val moduleOpt = arguments.getOptNoEmptyString("module")
        val detailed = arguments.getOptAs[Boolean]("detailed").getOrElse(false)
        ctx.indexingPromise.future.map { _ =>
          ctx.queryEngine.getSource(fqcn, pathOpt, moduleOpt, detailed) match {
            case Some((_, content)) =>
              CallToolResult
                .builder()
                .content(
                  createContent(content)
                )
                .isError(false)
                .build()
            case None =>
              CallToolResult
                .builder()
                .content(
                  createContent(s"Error: Source not found for symbol: $fqcn")
                )
                .isError(true)
                .build()
          }
        }.toMono
      },
    )
  }

  protected def registerAllTools(
      asyncServer: io.modelcontextprotocol.server.McpAsyncServer
  ): Unit = {
    asyncServer.addTool(createFileCompileTool()).subscribe()
    asyncServer.addTool(createCompileModuleTool()).subscribe()
    asyncServer.addTool(createCompileTool()).subscribe()
    asyncServer.addTool(createTestTool()).subscribe()
    asyncServer.addTool(createGlobSearchTool()).subscribe()
    asyncServer.addTool(createTypedGlobSearchTool()).subscribe()
    asyncServer.addTool(createInspectTool()).subscribe()
    asyncServer.addTool(createGetDocsTool()).subscribe()
    asyncServer.addTool(createGetUsagesTool()).subscribe()
    asyncServer.addTool(importBuildTool()).subscribe()
    asyncServer.addTool(createFindDepTool()).subscribe()
    asyncServer.addTool(createListModulesTool()).subscribe()
    asyncServer.addTool(createFormatTool()).subscribe()
    asyncServer.addTool(createGenerateScalafixRuleTool()).subscribe()
    asyncServer.addTool(createRunScalafixRuleTool()).subscribe()
    asyncServer.addTool(createListScalafixRulesTool()).subscribe()
    asyncServer.addTool(createGetSourceTool()).subscribe()
  }

  protected def buildCapabilities()
      : io.modelcontextprotocol.spec.McpSchema.ServerCapabilities =
    io.modelcontextprotocol.spec.McpSchema.ServerCapabilities
      .builder()
      .tools(true)
      .logging()
      .build()

  // Helper methods
  protected def withErrorHandling(
      f: (
          McpAsyncServerExchange,
          JMap[String, Object],
          McpToolContext,
      ) => Mono[CallToolResult]
  ): BiFunction[
    McpAsyncServerExchange,
    CallToolRequest,
    Mono[CallToolResult],
  ] = { (exchange, request) =>
    val arguments = request.arguments()
    try {
      Mono
        .usingWhen(
          Mono.fromFuture(resolveToolContext(arguments).asJava),
          (borrowed: BorrowedMcpToolContext) =>
            f(exchange, arguments, borrowed.context),
          (borrowed: BorrowedMcpToolContext) =>
            Mono.fromRunnable(() => borrowed.release()),
          (borrowed: BorrowedMcpToolContext, _: Throwable) =>
            Mono.fromRunnable(() => borrowed.release()),
          (borrowed: BorrowedMcpToolContext) =>
            Mono.fromRunnable(() => borrowed.release()),
        )
        .onErrorResume { e =>
          scribe.warn(
            s"Error while processing request: ${e.getMessage}, arguments: ${arguments.toJson}, stacktrace:" +
              e.getStackTrace.mkString("\n")
          )
          Mono.just(
            CallToolResult
              .builder()
              .content(
                createContent(
                  s"Error: ${e.getMessage}, arguments: ${arguments.toJson}"
                )
              )
              .isError(true)
              .build()
          )
        }
    } catch {
      case NonFatal(e) =>
        scribe.warn(
          s"Error while processing request: ${e.getMessage}, arguments: ${arguments.toJson}, stacktrace:" +
            e.getStackTrace.mkString("\n")
        )
        Mono.just(
          CallToolResult
            .builder()
            .content(
              createContent(
                s"Error: ${e.getMessage}, arguments: ${arguments.toJson}"
              )
            )
            .isError(true)
            .build()
        )
    }
  }

  // Implicit classes
  implicit protected class XtensionFuture[T](val f: Future[T]) {
    def toMono: Mono[T] = Mono.fromFuture(f.asJava)
  }

  implicit protected class XtensionArguments(
      val arguments: java.util.Map[String, Object]
  ) {
    def getFqcn: String =
      getAs[String]("fqcn").stripPrefix("_empty_.")

    def getAs[T](key: String): T =
      arguments.get(key) match {
        case null => throw new MissingArgumentException(key)
        case value =>
          Try(value.asInstanceOf[T]).toOption.getOrElse(
            throw new IncorrectArgumentTypeException(
              key,
              value.getClass.getName,
            )
          )
      }

    def getOptAs[T](key: String): Option[T] =
      arguments.get(key) match {
        case null => None
        case value => Try(value.asInstanceOf[T]).toOption
      }

    def getAsList[T](key: String)(implicit ct: ClassTag[T]): List[T] =
      try {
        arguments.get(key) match {
          case null => throw new MissingArgumentException(key)
          case value: String =>
            objectMapper
              .readValue(value, classOf[JList[T]])
              .asScala
              .toList
          case value: JList[_] =>
            value.asScala.collect { case value: T => value }.toList
        }
      } catch {
        case _: MissingArgumentException =>
          throw new MissingArgumentException(key)
        case _: Exception =>
          throw new IncorrectArgumentTypeException(
            key,
            s"Array[${ct.runtimeClass.getSimpleName}]",
          )
      }

    /**
     * Like getOptAs, but returns None if the value is an empty string (after trimming).
     */
    def getOptNoEmptyString(key: String): Option[String] =
      getOptAs[String](key).map(_.trim).filter(_.nonEmpty)

    def getPathOpt(
        key: String,
        ctx: McpToolContext,
    ): Option[AbsolutePath] =
      getOptAs[String](key)
        .filter(_.nonEmpty)
        .map(path => AbsolutePath(Path.of(path))(ctx.projectPath))

    def getFileInFocusOpt(ctx: McpToolContext): Option[AbsolutePath] =
      getPathOpt("fileInFocus", ctx)
        .orElse { ctx.focusedDocument() }

    def getFileInFocus(ctx: McpToolContext): AbsolutePath =
      getFileInFocusOpt(ctx)
        .getOrElse(throw MissingFileInFocusException)

    /**
     * Serialize arguments to JSON string for error reporting.
     */
    def toJson: String = {
      objectMapper.writeValueAsString(arguments)
    }
  }
}

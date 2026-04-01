package scala.meta.internal.metals.mcp

import scala.concurrent.Promise

import scala.meta.internal.metals.BuildTargets
import scala.meta.internal.metals.Compilations
import scala.meta.internal.metals.ConnectionProvider
import scala.meta.internal.metals.Diagnostics
import scala.meta.internal.metals.FormattingProvider
import scala.meta.internal.metals.ScalaVersionSelector
import scala.meta.io.AbsolutePath

import org.eclipse.lsp4j.services.LanguageClient

final case class McpToolContext(
    queryEngine: McpQueryEngine,
    projectPath: AbsolutePath,
    compilations: Compilations,
    focusedDocument: () => Option[AbsolutePath],
    diagnostics: Diagnostics,
    buildTargets: BuildTargets,
    mcpTestRunner: McpTestRunner,
    languageClient: LanguageClient,
    connectionProvider: ConnectionProvider,
    scalaVersionSelector: ScalaVersionSelector,
    formattingProvider: FormattingProvider,
    scalafixLlmRuleProvider: ScalafixLlmRuleProvider,
    indexingPromise: Promise[Unit],
)

final case class BorrowedMcpToolContext(
    context: McpToolContext,
    release: () => Unit,
)

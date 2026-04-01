package scala.meta.internal.metals.mcp

import java.net.InetSocketAddress
import java.nio.file.Files
import java.nio.file.Path
import java.time.Duration
import java.util.concurrent.ScheduledExecutorService
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong

import scala.collection.concurrent.TrieMap
import scala.concurrent.Await
import scala.concurrent.ExecutionContext
import scala.concurrent.ExecutionContextExecutorService
import scala.concurrent.Future
import scala.concurrent.duration.DurationInt
import scala.util.Failure
import scala.util.Success
import scala.util.control.NonFatal

import scala.meta.internal.metals.BuildInfo
import scala.meta.internal.metals.Cancelable
import scala.meta.internal.metals.MutableCancelable
import scala.meta.internal.metals.UserConfiguration
import scala.meta.io.AbsolutePath

import io.modelcontextprotocol.server.McpServer
import io.modelcontextprotocol.server.transport.HttpServletStreamableServerTransportProvider
import io.undertow.Undertow
import io.undertow.servlet.Servlets
import io.undertow.servlet.api.InstanceHandle

class GlobalStandaloneMcpService(
    port: Option[Int],
    scheduledExecutor: ScheduledExecutorService,
    initialUserConfig: Option[UserConfiguration] = None,
)(implicit ec: ExecutionContextExecutorService)
    extends Cancelable {
  initialUserConfig.foreach(uc =>
    scribe.info(s"User configuration to use in global MCP server: \n$uc")
  )

  private val cancelables = new MutableCancelable()
  private val isCancelled = new AtomicBoolean(false)
  private val registry = new GlobalStandaloneProjectRegistry(
    scheduledExecutor,
    initialUserConfig,
  )
  private val server = new GlobalMetalsMcpServer(port, registry)

  def startAndBlock(): Unit = {
    start()
    synchronized {
      while (!isCancelled.get()) {
        try {
          wait(1000)
        } catch {
          case _: InterruptedException =>
            isCancelled.set(true)
        }
      }
    }
  }

  def start(): Unit = {
    scribe.info("Starting global MCP server...")
    server.run()
    cancelables.add(server)
    cancelables.add(registry)
    scribe.info("Global MCP server started successfully")
  }

  override def cancel(): Unit = {
    if (isCancelled.compareAndSet(false, true)) {
      scribe.info("Cancelling global standalone MCP service...")
      try {
        cancelables.cancel()
      } catch {
        case NonFatal(e) =>
          scribe.warn("Error cancelling global MCP services", e)
      }
      synchronized {
        notifyAll()
      }
      scribe.info("Global standalone MCP service cancelled")
    }
  }
}

private final class GlobalMetalsMcpServer(
    port: Option[Int],
    registry: GlobalStandaloneProjectRegistry,
)(implicit
    protected val ec: ExecutionContext
) extends MetalsMcpTools {

  override protected val clientName: String = "metals-mcp-global"
  override protected val projectName: String = "metals-global"
  override protected def defaultToolContext: McpToolContext =
    throw new IllegalStateException(
      "Global MCP mode requires resolving a worktree-specific tool context"
    )
  override protected def requiresWorktreeArgument: Boolean = true

  override protected def resolveToolContext(
      arguments: java.util.Map[String, Object]
  ): Future[BorrowedMcpToolContext] = {
    val worktree = AbsolutePath(
      Path.of(arguments.getAs[String]("worktree")).toAbsolutePath.normalize()
    )
    registry.borrow(worktree)
  }

  override def run(): Unit = {
    val servlet = new HttpServletStreamableServerTransportProvider.Builder()
      .jsonMapper(jsonMapper)
      .mcpEndpoint(MetalsMcpServer.mcpEndpoint)
      .keepAliveInterval(Duration.ofSeconds(30))
      .build()

    val asyncServer = McpServer
      .async(servlet)
      .serverInfo(projectName, BuildInfo.metalsVersion)
      .capabilities(buildCapabilities())
      .build()

    cancelable.add(() => asyncServer.close())
    registerAllTools(asyncServer)

    val servletDeployment = Servlets
      .deployment()
      .setClassLoader(classOf[GlobalMetalsMcpServer].getClassLoader())
      .setContextPath("/")
      .setDeploymentName("global-sse-server.war")
      .addServlets(
        Servlets
          .servlet(
            "GlobalSseServlet",
            classOf[HttpServletStreamableServerTransportProvider],
            () =>
              new InstanceHandle[HttpServletStreamableServerTransportProvider] {
                override def getInstance()
                    : HttpServletStreamableServerTransportProvider = servlet
                override def release(): Unit = servlet.close()
              },
          )
          .setAsyncSupported(true)
          .addMapping("/*")
      )

    val manager = Servlets.defaultContainer()
    val deployment = manager.addDeployment(servletDeployment)
    deployment.deploy()

    val undertowServer = Undertow
      .builder()
      .addHttpListener(port.getOrElse(0), "localhost")
      .setHandler(deployment.start())
      .build()
    undertowServer.start()

    val listenerInfo = undertowServer.getListenerInfo()
    val boundPort =
      listenerInfo.get(0).getAddress().asInstanceOf[InetSocketAddress].getPort()

    scribe.info(
      s"To connect to the global Metals MCP server use `http` transport type and url: http://localhost:$boundPort/mcp."
    )

    cancelable.add(() => undertowServer.stop())
  }
}

private final class GlobalStandaloneProjectRegistry(
    scheduledExecutor: ScheduledExecutorService,
    initialUserConfig: Option[UserConfiguration],
)(implicit ec: ExecutionContextExecutorService)
    extends Cancelable {
  private case class Entry(
      handle: StandaloneProjectHandle,
      activeRequests: AtomicInteger = new AtomicInteger(0),
      lastUsedNanos: AtomicLong = new AtomicLong(System.nanoTime()),
  ) extends Cancelable {
    def borrow(): BorrowedMcpToolContext = {
      activeRequests.incrementAndGet()
      touch()
      BorrowedMcpToolContext(
        handle.toolContext,
        () => {
          touch()
          activeRequests.decrementAndGet()
        },
      )
    }

    def touch(): Unit = {
      lastUsedNanos.set(System.nanoTime())
    }

    def isIdle(nowNanos: Long, ttlNanos: Long): Boolean =
      activeRequests.get() == 0 && (nowNanos - lastUsedNanos.get()) >= ttlNanos

    override def cancel(): Unit = handle.cancel()
  }

  private val handles = TrieMap.empty[AbsolutePath, Future[Entry]]
  private val isCancelled = new AtomicBoolean(false)
  private val idleTtl = 15.minutes
  private val idleTtlNanos = idleTtl.toNanos
  private val reapEvery = 5.minutes

  private val reaper = scheduledExecutor.scheduleAtFixedRate(
    () => reapIdleEntries(),
    reapEvery.toMinutes,
    reapEvery.toMinutes,
    TimeUnit.MINUTES,
  )

  def borrow(worktree: AbsolutePath): Future[BorrowedMcpToolContext] =
    entryFor(worktree).map { entry =>
      if (isCancelled.get()) {
        entry.cancel()
        throw new IllegalStateException(
          "Global MCP worktree registry is shutting down"
        )
      } else entry.borrow()
    }

  private def entryFor(worktree: AbsolutePath): Future[Entry] = synchronized {
    if (isCancelled.get()) {
      Future.failed(
        new IllegalStateException("Global MCP worktree registry is shut down")
      )
    } else {
      handles.get(worktree) match {
        case Some(existing) => existing
        case None =>
          val created = Future(createEntry(worktree))
          handles.put(worktree, created)
          created.onComplete {
            case Failure(_) =>
              synchronized {
                handles.remove(worktree, created)
              }
            case Success(entry) =>
              if (isCancelled.get()) entry.cancel()
              else entry.touch()
          }
          created
      }
    }
  }

  private def createEntry(worktree: AbsolutePath): Entry = {
    if (!Files.isDirectory(worktree.toNIO)) {
      throw new IllegalArgumentException(
        s"Worktree path does not exist or is not a directory: $worktree"
      )
    }

    scribe.info(s"Initializing Metals for worktree: $worktree")
    val handle =
      StandaloneProjectHandle.create(
        worktree,
        scheduledExecutor,
        initialUserConfig,
      )
    try {
      Await.result(handle.projectMetalsLspService.initialized(), 2.minutes)
      scribe.info(s"Metals initialization completed for worktree: $worktree")
      Entry(handle)
    } catch {
      case NonFatal(e) =>
        handle.cancel()
        throw e
    }
  }

  private def reapIdleEntries(): Unit = {
    val now = System.nanoTime()
    handles.foreach { case (worktree, futureEntry) =>
      futureEntry.value match {
        case Some(Success(entry))
            if entry.isIdle(now, idleTtlNanos) && handles.remove(
              worktree,
              futureEntry,
            ) =>
          scribe.info(s"Evicting idle Metals worktree: $worktree")
          entry.cancel()
        case Some(Failure(_)) =>
          handles.remove(worktree, futureEntry)
        case _ => ()
      }
    }
  }

  override def cancel(): Unit = {
    if (isCancelled.compareAndSet(false, true)) {
      reaper.cancel(false)
      val entries = synchronized {
        val snapshot = handles.values.toList
        handles.clear()
        snapshot
      }
      entries.foreach { futureEntry =>
        futureEntry.value match {
          case Some(Success(entry)) =>
            entry.cancel()
          case _ => ()
        }
      }
    }
  }
}

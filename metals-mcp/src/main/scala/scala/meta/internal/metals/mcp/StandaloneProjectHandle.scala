package scala.meta.internal.metals.mcp

import java.util.concurrent.ScheduledExecutorService
import java.util.concurrent.atomic.AtomicBoolean

import scala.concurrent.ExecutionContextExecutorService
import scala.concurrent.Future

import scala.meta.internal.metals.BspStatus
import scala.meta.internal.metals.Cancelable
import scala.meta.internal.metals.ClientConfiguration
import scala.meta.internal.metals.MetalsServerConfig
import scala.meta.internal.metals.MetalsServerInputs
import scala.meta.internal.metals.ModuleStatus
import scala.meta.internal.metals.ProjectMetalsLspService
import scala.meta.internal.metals.StatusBar
import scala.meta.internal.metals.Time
import scala.meta.internal.metals.TimerProvider
import scala.meta.internal.metals.UserConfiguration
import scala.meta.internal.metals.WorkDoneProgress
import scala.meta.internal.metals.clients.language.ConfiguredLanguageClient
import scala.meta.internal.metals.doctor.HeadDoctor
import scala.meta.io.AbsolutePath

private[mcp] final class StandaloneProjectHandle private (
    val workspace: AbsolutePath,
    val projectMetalsLspService: ProjectMetalsLspService,
    private val mcpClient: ConfiguredLanguageClient,
    private val statusBar: StatusBar,
    private val workDoneProgress: WorkDoneProgress,
) extends Cancelable {
  private val isCancelled = new AtomicBoolean(false)

  def toolContext: McpToolContext = projectMetalsLspService.mcpToolContext

  override def cancel(): Unit = {
    if (isCancelled.compareAndSet(false, true)) {
      projectMetalsLspService.cancel()
      statusBar.cancel()
      workDoneProgress.cancel()
      mcpClient.shutdown()
    }
  }
}

private[mcp] object StandaloneProjectHandle {
  def create(
      workspace: AbsolutePath,
      scheduledExecutor: ScheduledExecutorService,
      initialUserConfig: Option[UserConfiguration],
  )(implicit
      ec: ExecutionContextExecutorService
  ): StandaloneProjectHandle = {
    val time: Time = Time.system
    val clientConfig = ClientConfiguration(MetalsServerConfig.default)
    val mcpClient = new ConfiguredLanguageClient(
      new McpLanguageClient(workspace),
      clientConfig,
      None,
    )
    val statusBar = new StatusBar(mcpClient, time)
    val timerProvider = new TimerProvider(time)
    val workDoneProgress = new WorkDoneProgress(mcpClient, time)
    val headDoctor = new HeadDoctor(
      () => List.empty,
      () => Future.successful(None),
      clientConfig,
      mcpClient,
      isHttpEnabled = false,
    )
    var projectMetalsLspService: ProjectMetalsLspService = null
    lazy val moduleStatus: ModuleStatus =
      new ModuleStatus(
        mcpClient,
        () => None,
        _ => projectMetalsLspService,
        clientConfig.icons(),
      )
    val bspStatus = new BspStatus(
      mcpClient,
      isBspStatusProvider = false,
    )
    val serverInputs = MetalsServerInputs.productionConfiguration.copy(
      initialUserConfig = initialUserConfig.getOrElse(UserConfiguration.default)
    )
    projectMetalsLspService = new ProjectMetalsLspService(
      ec,
      scheduledExecutor,
      serverInputs,
      mcpClient,
      StandaloneMcpService.defaultInitializeParams,
      clientConfig,
      statusBar,
      () => None,
      timerProvider,
      () => (),
      workspace,
      None,
      headDoctor,
      bspStatus,
      workDoneProgress,
      maxScalaCliServers = 3,
      moduleStatus,
    )

    new StandaloneProjectHandle(
      workspace,
      projectMetalsLspService,
      mcpClient,
      statusBar,
      workDoneProgress,
    )
  }
}

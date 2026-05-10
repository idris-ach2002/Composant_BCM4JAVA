package fr.sorbonne_u.cps.meteo.composants.clients_privileges;

import java.time.Instant;
import java.util.concurrent.atomic.AtomicInteger;

import fr.sorbonne_u.components.AbstractComponent;
import fr.sorbonne_u.components.utils.tests.TestScenario;
import fr.sorbonne_u.cps.pubsub.exceptions.AlreadyExistingChannelException;
import fr.sorbonne_u.cps.pubsub.exceptions.ChannelQuotaExceededException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownChannelException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownClientException;
import fr.sorbonne_u.cps.pubsub.interfaces.RegistrationCI.RegistrationClass;
import fr.sorbonne_u.cps.pubsub.plugins.PrivilegedClientPlugin;
import fr.sorbonne_u.cps.pubsub.plugins.RegistrationPlugin;
import fr.sorbonne_u.cps.pubsub.plugins.client.ReceivingPlugin;
import fr.sorbonne_u.cps.pubsub.system.distributed.DistributedBrokerPortURIs;
import fr.sorbonne_u.utils.aclocks.ClocksServer;

/**
 * Administrateur PREMIUM : gère les canaux via PrivilegedClientPlugin.
 * Compatible tests temporisés (TestScenario).
 */
public class Administrator extends AbstractComponent {
	/**
	 * Number of component service threads reserved for this component.
	 */
	public static final int NB_THREADS = 1;
	/**
	 * Number of schedulable component threads reserved for timed tasks.
	 */
	public static final int NB_SCHEDULABLE_THREADS = 1;

	/**
	 * Shared counter used to build deterministic default identifiers.
	 */
	private static final AtomicInteger COUNTER = new AtomicInteger(0);
	/**
	 * Numeric identifier used to distinguish this client in traces.
	 */
	protected final int id = COUNTER.incrementAndGet();

	/**
	 * Timed scenario driving the deterministic actions of this component.
	 */
	protected final TestScenario testScenario;

	/**
	 * URI used to install the component registration plug-in.
	 */
	protected static final String REG_PLUGIN_URI = "admin-registration-plugin";
	/**
	 * URI used to install the component receiving plug-in.
	 */
	protected static final String REC_PLUGIN_URI = "admin-receiving-plugin";
	/**
	 * URI used to install the component privileged-client plug-in.
	 */
	protected static final String PRIV_PLUGIN_URI = "admin-privileged-plugin";

	/**
	 * Registration plug-in used to declare the client and its subscriptions to the broker.
	 */
	protected RegistrationPlugin regPlugin;
	/**
	 * Receiving plug-in exposing the client reception port and dispatching delivered messages.
	 */
	protected ReceivingPlugin receivingPlugin;
	/**
	 * Privileged plug-in used to create, configure and destroy broker channels.
	 */
	protected PrivilegedClientPlugin privPlugin;

	/**
	 * Create an instance of <code>Administrator</code>.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code reflectionInboundPortURI != null && !reflectionInboundPortURI.isEmpty()}
	 * post	{@code this.testScenario == testScenario}
	 * </pre>
	 *
	 * @param reflectionInboundPortURI	the reflection inbound port uri used by this operation.
	 * @param testScenario	the test scenario used by this operation.
	 * @param wx	the wx used by this operation.
	 * @param wy	the wy used by this operation.
	 * @throws Exception	if the operation cannot be completed.
	 */
	protected Administrator(String reflectionInboundPortURI, TestScenario testScenario, int wx, int wy) throws Exception {
		super(reflectionInboundPortURI, NB_THREADS, NB_SCHEDULABLE_THREADS);
		this.testScenario = testScenario;

		this.getTracer().setTitle("Administrator(PREMIUM)<" + id + "> " + reflectionInboundPortURI);
		this.getTracer().setRelativePosition(wx, wy);
		this.toggleTracing();
	}

	/**
	 * Implementation of the inherited <code>execute</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	the component execution phase has been started.
	 * </pre>
	 *
	 * @throws Exception	if the operation cannot be completed.
	 */
	@Override
	public synchronized void execute() throws Exception {
		super.execute();

		// Plug-ins de base (toujours prêts avant le scénario)
		this.regPlugin = new RegistrationPlugin();
			this.regPlugin.setBrokerRegistrationInboundURI(DistributedBrokerPortURIs.localRegistrationPortURI());
		this.regPlugin.setPluginURI(REG_PLUGIN_URI + "-" + id);
		this.installPlugin(this.regPlugin);

		this.receivingPlugin = new ReceivingPlugin();
		this.receivingPlugin.setPluginURI(REC_PLUGIN_URI + "-" + id);
		this.installPlugin(this.receivingPlugin);

		this.regPlugin.setReceptionPortURI(this.receivingPlugin.getReceptionPortURI());
		this.receivingPlugin.setRegistrationPlugin(this.regPlugin);

		this.receivingPlugin.setMessageHandler((channel, msg) -> {
			Object p = (msg == null ? null : msg.getPayload());
			this.traceMessage("[ADMIN] received on " + channel + " payload=" + String.valueOf(p) + "\n");
		});

		// Mode temporisé
		if (this.testScenario != null) {
			this.initialiseClock(ClocksServer.STANDARD_INBOUNDPORT_URI, this.testScenario.getClockURI());
			this.executeTestScenario(this.testScenario);
		}
	}

	// ---------------------------------------------------------------------
	// Test actions (appelées depuis TestStep)
	// ---------------------------------------------------------------------

	/**
	 * Execute the <code>doRegisterPremium</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	the component is registered in the publication/subscription system.
	 * </pre>
	 *
	 */
	public void doRegisterPremium() {
		try {
			this.regPlugin.register(RegistrationClass.PREMIUM);
			this.traceMessage("[ADMIN] registered PREMIUM, brokerPrivURI=" + this.regPlugin.getBrokerPublishingInboundURI() + "\n");
		} catch (Exception e) {
			this.traceMessage("[ADMIN] register PREMIUM failed: " + e + "\n");
		}
	}

	/**
	 * Execute the <code>doInstallPrivilegedPlugin</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	the required plug-ins and ports are installed on the component.
	 * </pre>
	 *
	 */
	public void doInstallPrivilegedPlugin() {
		try {
			this.privPlugin = new PrivilegedClientPlugin();
			this.privPlugin.setPluginURI(PRIV_PLUGIN_URI + "-" + id);
			this.privPlugin.setReceptionPortURI(this.receivingPlugin.getReceptionPortURI());
			this.privPlugin.setRegistrationPlugin(this.regPlugin);
			this.installPlugin(this.privPlugin);
			this.traceMessage("[ADMIN] PrivilegedClientPlugin installed.\n");
		} catch (Exception e) {
			this.traceMessage("[ADMIN] install privileged plugin failed: " + e + "\n");
		}
	}

	/**
	 * Execute the <code>doCreateChannel</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code channel != null && !channel.isEmpty()}
	 * post	the requested channel creation has been submitted.
	 * </pre>
	 *
	 * @param channel	the channel used by this operation.
	 */
	public void doCreateChannel(String channel) {
		try {
			this.privPlugin.createChannel(channel);
			this.traceMessage("[ADMIN] created channel " + channel + "\n");
		} catch (AlreadyExistingChannelException e) {
			this.traceMessage("[ADMIN] createChannel already exists: " + channel + "\n");
		} catch (ChannelQuotaExceededException e) {
			this.traceMessage("[ADMIN] createChannel quota exceeded: " + e.getMessage() + "\n");
		} catch (UnknownClientException e) {
			this.traceMessage("[ADMIN] createChannel unknown client: " + e.getMessage() + "\n");
		} catch (Exception e) {
			this.traceMessage("[ADMIN] createChannel failed: " + e + "\n");
		}
	}

	/**
	 * Execute the <code>doDestroyChannel</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code channel != null && !channel.isEmpty()}
	 * post	the requested channel destruction has been submitted.
	 * </pre>
	 *
	 * @param channel	the channel used by this operation.
	 */
	public void doDestroyChannel(String channel) {
		try {
			this.privPlugin.destroyChannel(channel);
			this.traceMessage("[ADMIN] destroyed channel " + channel + "\n");
		} catch (UnknownChannelException e) {
			this.traceMessage("[ADMIN] destroyChannel unknown channel: " + channel + "\n");
		} catch (UnknownClientException e) {
			this.traceMessage("[ADMIN] destroyChannel unknown client: " + e.getMessage() + "\n");
		} catch (Exception e) {
			this.traceMessage("[ADMIN] destroyChannel failed: " + e + "\n");
		}
	}

	/**
	 * Execute the <code>doDestroyChannelNow</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code channel != null && !channel.isEmpty()}
	 * post	the requested channel destruction has been submitted.
	 * </pre>
	 *
	 * @param channel	the channel used by this operation.
	 */
	public void doDestroyChannelNow(String channel) {
		try {
			this.privPlugin.destroyChannelNow(channel);
			this.traceMessage("[ADMIN] destroyChannelNow(" + channel + ") done at " + Instant.now() + "\n");
		} catch (UnknownChannelException e) {
			this.traceMessage("[ADMIN] destroyChannelNow unknown channel: " + channel + "\n");
		} catch (UnknownClientException e) {
			this.traceMessage("[ADMIN] destroyChannelNow unknown client: " + e.getMessage() + "\n");
		} catch (Exception e) {
			this.traceMessage("[ADMIN] destroyChannelNow failed: " + e + "\n");
		}
	}

	/**
	 * Implementation of the inherited <code>finalise</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// component ports are disconnected.
	 * </pre>
	 *
	 * @throws Exception	if the operation cannot be completed.
	 */
	@Override
	public synchronized void finalise() throws Exception {
		try { if (this.isInstalled(PRIV_PLUGIN_URI + "-" + id)) this.uninstallPlugin(PRIV_PLUGIN_URI + "-" + id); } catch (Exception ignore) {}
		try { if (this.isInstalled(REC_PLUGIN_URI + "-" + id)) this.uninstallPlugin(REC_PLUGIN_URI + "-" + id); } catch (Exception ignore) {}
		try { if (this.isInstalled(REG_PLUGIN_URI + "-" + id)) this.uninstallPlugin(REG_PLUGIN_URI + "-" + id); } catch (Exception ignore) {}
		super.finalise();
	}


}

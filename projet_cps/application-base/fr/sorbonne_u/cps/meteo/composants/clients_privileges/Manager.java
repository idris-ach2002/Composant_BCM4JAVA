package fr.sorbonne_u.cps.meteo.composants.clients_privileges;

import java.util.concurrent.atomic.AtomicInteger;

import fr.sorbonne_u.components.AbstractComponent;
import fr.sorbonne_u.components.exceptions.ComponentShutdownException;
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
 * Manager STANDARD : couverture clients privilégiés + test quota.
 * Compatible tests temporisés (TestScenario).
 */
public class Manager extends AbstractComponent {
	public static final int NB_THREADS = 1;
	public static final int NB_SCHEDULABLE_THREADS = 1;

	private static final AtomicInteger COUNTER = new AtomicInteger(0);
	protected final int id = COUNTER.incrementAndGet();

	protected final TestScenario testScenario;

	protected static final String REG_PLUGIN_URI = "std-manager-registration-plugin";
	protected static final String REC_PLUGIN_URI = "std-manager-receiving-plugin";
	protected static final String PRIV_PLUGIN_URI = "std-manager-privileged-plugin";

	protected RegistrationPlugin regPlugin;
	protected ReceivingPlugin receivingPlugin;
	protected PrivilegedClientPlugin privPlugin;

	protected Manager(String reflectionInboundPortURI, TestScenario testScenario, int wx, int wy) throws Exception {
		super(reflectionInboundPortURI, NB_THREADS, NB_SCHEDULABLE_THREADS);
		this.testScenario = testScenario;

		this.getTracer().setTitle("StandardManager(STANDARD)<" + id + "> " + reflectionInboundPortURI);
		this.getTracer().setRelativePosition(wx, wy);
		this.toggleTracing();
	}

	@Override
	public synchronized void execute() throws Exception {
		super.execute();

		// Plug-ins de base prêts avant le scénario
		this.regPlugin = new RegistrationPlugin();
			this.regPlugin.setBrokerRegistrationInboundURI(DistributedBrokerPortURIs.localRegistrationPortURI());
		this.regPlugin.setPluginURI(REG_PLUGIN_URI + "-" + id);
		this.installPlugin(this.regPlugin);

		this.receivingPlugin = new ReceivingPlugin();
		this.receivingPlugin.setPluginURI(REC_PLUGIN_URI + "-" + id);
		this.installPlugin(this.receivingPlugin);

		this.regPlugin.setReceptionPortURI(this.receivingPlugin.getReceptionPortURI());
		this.receivingPlugin.setRegistrationServicesReference(this.regPlugin.getRegistrationServicesReference());

		this.receivingPlugin.setMessageHandler((channel, msg) -> {
			Object p = (msg == null ? null : msg.getPayload());
			this.traceMessage("[MANAGER] received on " + channel + " payload=" + String.valueOf(p) + "\n");
		});

		if (this.testScenario != null) {
			this.initialiseClock(ClocksServer.STANDARD_INBOUNDPORT_URI, this.testScenario.getClockURI());
			this.executeTestScenario(this.testScenario);
		}
	}

	// ---------------------------------------------------------------------
	// Test actions
	// ---------------------------------------------------------------------

	public void doRegisterStandard() {
		try {
			this.regPlugin.register(RegistrationClass.STANDARD);
			this.traceMessage("[MANAGER] registered STANDARD, brokerPrivURI=" + this.regPlugin.getBrokerPublishingInboundURI() + "\n");
		} catch (Exception e) {
			this.traceMessage("[MANAGER] register STANDARD failed: " + e + "\n");
		}
	}

	public void doInstallPrivilegedPlugin() {
		try {
			String brokerPrivURI = this.regPlugin.getBrokerPublishingInboundURI();
			this.privPlugin = new PrivilegedClientPlugin();
			this.privPlugin.setPluginURI(PRIV_PLUGIN_URI + "-" + id);
			this.privPlugin.setBrokerPrivilegedInboundURI(brokerPrivURI);
			this.privPlugin.setReceptionPortURI(this.receivingPlugin.getReceptionPortURI());
			this.privPlugin.setRegistrationServicesReference(this.regPlugin.getRegistrationServicesReference());
			this.installPlugin(this.privPlugin);
			this.traceMessage("[MANAGER] PrivilegedClientPlugin installed.\n");
		} catch (Exception e) {
			this.traceMessage("[MANAGER] install privileged plugin failed: " + e + "\n");
		}
	}

	public void doCreateUntilQuota(String prefix, int attempts) {
		for (int i = 1; i <= attempts; i++) {
			String ch = prefix + i;
			try {
				this.privPlugin.createChannel(ch);
				this.traceMessage("[MANAGER] created " + ch + "\n");
			} catch (ChannelQuotaExceededException e) {
				this.traceMessage("[MANAGER] quota reached as expected when creating " + ch + ": " + e.getMessage() + "\n");
				return;
			} catch (AlreadyExistingChannelException e) {
				this.traceMessage("[MANAGER] already exists: " + ch + "\n");
			} catch (UnknownClientException e) {
				this.traceMessage("[MANAGER] unknown client (not registered?) " + e.getMessage() + "\n");
				return;
			} catch (Exception e) {
				this.traceMessage("[MANAGER] createChannel failed: " + e + "\n");
				return;
			}
		}
	}

	public void doDestroyChannel(String channel) {
		try {
			this.privPlugin.destroyChannel(channel);
			this.traceMessage("[MANAGER] destroyed " + channel + "\n");
		} catch (UnknownChannelException e) {
			this.traceMessage("[MANAGER] destroy unknown channel: " + channel + "\n");
		} catch (UnknownClientException e) {
			this.traceMessage("[MANAGER] destroy unknown client: " + e.getMessage() + "\n");
		} catch (Exception e) {
			this.traceMessage("[MANAGER] destroy failed: " + e + "\n");
		}
	}

	@Override
	public synchronized void finalise() throws Exception {
		try { if (this.isInstalled(PRIV_PLUGIN_URI + "-" + id)) this.uninstallPlugin(PRIV_PLUGIN_URI + "-" + id); } catch (Exception ignore) {}
		try { if (this.isInstalled(REC_PLUGIN_URI + "-" + id)) this.uninstallPlugin(REC_PLUGIN_URI + "-" + id); } catch (Exception ignore) {}
		try { if (this.isInstalled(REG_PLUGIN_URI + "-" + id)) this.uninstallPlugin(REG_PLUGIN_URI + "-" + id); } catch (Exception ignore) {}
		super.finalise();
	}

	@Override
	public synchronized void shutdown() throws ComponentShutdownException {
		super.shutdown();
	}

}
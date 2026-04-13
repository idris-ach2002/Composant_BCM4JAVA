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
	public static final int NB_THREADS = 1;
	public static final int NB_SCHEDULABLE_THREADS = 1;

	private static final AtomicInteger COUNTER = new AtomicInteger(0);
	protected final int id = COUNTER.incrementAndGet();

	protected final TestScenario testScenario;

	protected static final String REG_PLUGIN_URI = "admin-registration-plugin";
	protected static final String REC_PLUGIN_URI = "admin-receiving-plugin";
	protected static final String PRIV_PLUGIN_URI = "admin-privileged-plugin";

	protected RegistrationPlugin regPlugin;
	protected ReceivingPlugin receivingPlugin;
	protected PrivilegedClientPlugin privPlugin;

	protected Administrator(String reflectionInboundPortURI, TestScenario testScenario, int wx, int wy) throws Exception {
		super(reflectionInboundPortURI, NB_THREADS, NB_SCHEDULABLE_THREADS);
		this.testScenario = testScenario;

		this.getTracer().setTitle("Administrator(PREMIUM)<" + id + "> " + reflectionInboundPortURI);
		this.getTracer().setRelativePosition(wx, wy);
		this.toggleTracing();
	}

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
		this.receivingPlugin.setRegistrationServicesReference(this.regPlugin.getRegistrationServicesReference());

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

	public void doRegisterPremium() {
		try {
			this.regPlugin.register(RegistrationClass.PREMIUM);
			this.traceMessage("[ADMIN] registered PREMIUM, brokerPrivURI=" + this.regPlugin.getBrokerPublishingInboundURI() + "\n");
		} catch (Exception e) {
			this.traceMessage("[ADMIN] register PREMIUM failed: " + e + "\n");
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
			this.traceMessage("[ADMIN] PrivilegedClientPlugin installed.\n");
		} catch (Exception e) {
			this.traceMessage("[ADMIN] install privileged plugin failed: " + e + "\n");
		}
	}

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

	@Override
	public synchronized void finalise() throws Exception {
		try { if (this.isInstalled(PRIV_PLUGIN_URI + "-" + id)) this.uninstallPlugin(PRIV_PLUGIN_URI + "-" + id); } catch (Exception ignore) {}
		try { if (this.isInstalled(REC_PLUGIN_URI + "-" + id)) this.uninstallPlugin(REC_PLUGIN_URI + "-" + id); } catch (Exception ignore) {}
		try { if (this.isInstalled(REG_PLUGIN_URI + "-" + id)) this.uninstallPlugin(REG_PLUGIN_URI + "-" + id); } catch (Exception ignore) {}
		super.finalise();
	}


}
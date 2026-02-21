package fr.sorbonne_u.cps.meteo.composants.clients_privileges;

import java.time.Instant;
import java.util.Hashtable;
import java.util.concurrent.atomic.AtomicInteger;

import fr.sorbonne_u.components.AbstractComponent;
import fr.sorbonne_u.components.exceptions.ComponentShutdownException;
import fr.sorbonne_u.cps.meteo.composants.plugins.PrivilegedClientPlugin;
import fr.sorbonne_u.cps.meteo.composants.plugins.RegistrationPlugin;
import fr.sorbonne_u.cps.meteo.composants.plugins.client.ReceivingPlugin;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageI;
import fr.sorbonne_u.cps.pubsub.interfaces.RegistrationCI.RegistrationClass;
import fr.sorbonne_u.cps.pubsub.system.Message;

/**
 * A PREMIUM privileged client used to test:
 * - attempting to destroy a channel created by another client
 * - downgrading from PREMIUM to FREE (loss of admin rights)
 */
public class PremiumSupervisor extends AbstractComponent {
	public static final int NB_THREADS = 1;
	private static final AtomicInteger COUNTER = new AtomicInteger(0);
	protected final int id = COUNTER.incrementAndGet();

	protected static final String REG_PLUGIN_URI = "premium-registration-plugin";
	protected static final String REC_PLUGIN_URI = "premium-receiving-plugin";
	protected static final String PRIV_PLUGIN_URI = "premium-privileged-plugin";

	public static final String CH_PREMIUM = "premium-admin";

	protected RegistrationPlugin regPlugin;
	protected ReceivingPlugin recPlugin;
	protected PrivilegedClientPlugin privPlugin;

	protected PremiumSupervisor(int wx, int wy) throws Exception {
		super(NB_THREADS, 0);
		this.getTracer().setTitle(this.getClass().getSimpleName() + " <" + id + ">");
		this.getTracer().setRelativePosition(wx, wy);
		this.toggleTracing();
	}

	@Override
	public synchronized void execute() throws Exception {
		super.execute();

		this.regPlugin = new RegistrationPlugin();
		this.regPlugin.setPluginURI(REG_PLUGIN_URI + "-" + id);
		this.installPlugin(this.regPlugin);

		this.recPlugin = new ReceivingPlugin();
		this.recPlugin.setPluginURI(REC_PLUGIN_URI + "-" + id);
		this.installPlugin(this.recPlugin);

		this.regPlugin.setReceptionPortURI(this.recPlugin.getReceptionPortURI());
		this.recPlugin.setRegistrationServicesReference(this.regPlugin.getRegistrationServicesReference());

		this.recPlugin.setMessageHandler((ch, msg) -> {
			Object p = (msg == null ? null : msg.getPayload());
			this.traceMessage("[PREMIUM] received on " + ch + " payload=" + String.valueOf(p) + "\n");
		});

		this.regPlugin.register(RegistrationClass.PREMIUM);
		String brokerPrivURI = this.regPlugin.getBrokerPublishingInboundURI();
		this.traceMessage("[PREMIUM] registered PREMIUM, brokerPrivURI=" + brokerPrivURI + "\n");

		this.privPlugin = new PrivilegedClientPlugin();
		this.privPlugin.setPluginURI(PRIV_PLUGIN_URI + "-" + id);
		this.privPlugin.setBrokerPrivilegedInboundURI(brokerPrivURI);
		this.privPlugin.setReceptionPortURI(this.recPlugin.getReceptionPortURI());
		this.privPlugin.setRegistrationServicesReference(this.regPlugin.getRegistrationServicesReference());
		this.installPlugin(this.privPlugin);

		// Wait for the STANDARD manager to create its channels.
		Thread.sleep(800);

		// Try to destroy a channel created by someone else: should be rejected.
		try {
			this.traceMessage("[PREMIUM] attempting to destroy чужой channel " + PrivilegedChannelManager.CH_WIND + "\n");
			this.privPlugin.destroyChannel(PrivilegedChannelManager.CH_WIND);
			this.traceMessage("[PREMIUM] unexpected: destroy succeeded?!\n");
		} catch (Exception e) {
			this.traceMessage("[PREMIUM] destroy rejected as expected: " + e.getMessage() + "\n");
		}

		// Create its own premium channel.
		try {
			this.privPlugin.createChannel(CH_PREMIUM);
			this.traceMessage("[PREMIUM] created " + CH_PREMIUM + "\n");
		} catch (Exception e) {
			this.traceMessage("[PREMIUM] createChannel failed: " + e + "\n");
		}

		Thread.sleep(1200);

		publishStatus("premium status: ok", true);
		publishStatus("premium status: meh", false);

		Thread.sleep(800);

		// Downgrade to FREE then try creating again (must fail).
		try {
			this.regPlugin.modifyServiceClass(RegistrationClass.FREE);
			this.traceMessage("[PREMIUM] downgraded to FREE (should lose admin rights)\n");
			this.privPlugin.createChannel("should-fail-after-downgrade");
			this.traceMessage("[PREMIUM] unexpected: create succeeded after downgrade?!\n");
		} catch (Exception e) {
			this.traceMessage("[PREMIUM] create rejected after downgrade as expected: " + e.getMessage() + "\n");
		}

		Thread.sleep(2500);
	}

	protected void publishStatus(String text, boolean ok) throws Exception {
		Hashtable<String, java.io.Serializable> props = new Hashtable<>();
		props.put("kind", "status");
		props.put("ok", Boolean.valueOf(ok));
		MessageI msg = new Message(text, props, Instant.now());
		this.traceMessage("[PREMIUM] publish on " + CH_PREMIUM + " ok=" + ok + " text=" + text + "\n");
		this.privPlugin.getPrivilegedClientServicesReference().publish(
				this.recPlugin.getReceptionPortURI(), CH_PREMIUM, msg);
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

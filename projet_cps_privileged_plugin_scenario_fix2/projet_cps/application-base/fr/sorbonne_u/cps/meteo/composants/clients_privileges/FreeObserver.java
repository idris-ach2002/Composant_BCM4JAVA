package fr.sorbonne_u.cps.meteo.composants.clients_privileges;

import java.util.concurrent.atomic.AtomicInteger;

import fr.sorbonne_u.components.AbstractComponent;
import fr.sorbonne_u.components.exceptions.ComponentShutdownException;
import fr.sorbonne_u.cps.meteo.composants.plugins.RegistrationPlugin;
import fr.sorbonne_u.cps.meteo.composants.plugins.client.ReceivingPlugin;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownClientException;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageFilterI;
import fr.sorbonne_u.cps.pubsub.interfaces.RegistrationCI.RegistrationClass;
import fr.sorbonne_u.cps.pubsub.system.MessageFilter;

/**
 * A FREE client that waits for channels created by privileged clients,
 * then subscribes with/without filters and prints received messages.
 */
public class FreeObserver extends AbstractComponent {
	public static final int NB_THREADS = 1;
	private static final AtomicInteger COUNTER = new AtomicInteger(0);
	protected final int id = COUNTER.incrementAndGet();

	protected static final String REG_PLUGIN_URI = "observer-registration-plugin";
	protected static final String REC_PLUGIN_URI = "observer-receiving-plugin";

	protected RegistrationPlugin regPlugin;
	protected ReceivingPlugin recPlugin;

	protected FreeObserver(int wx, int wy) throws Exception {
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

		this.recPlugin.setMessageHandler((channel, msg) -> {
			Object payload = (msg == null ? null : msg.getPayload());
			this.traceMessage("[OBSERVER] received on " + channel + " payload=" + String.valueOf(payload)
				+ " props=" + (msg == null ? "null" : msg.getProperties()) + "\n");
		});

		this.regPlugin.register(RegistrationClass.FREE);
		this.traceMessage("[OBSERVER] registered FREE.\n");

		// Wait for channels to appear (no race gambling).
		waitForChannel(PrivilegedChannelManager.CH_ALERTS, 10_000);
		waitForChannel(PrivilegedChannelManager.CH_WIND, 10_000);
		waitForChannel(PremiumSupervisor.CH_PREMIUM, 10_000);

		// Subscribe to prio-alerts with a filter: priority == true
		MessageFilterI prioOnly = new MessageFilter(
			new MessageFilter.PropertyFilterI[] {
				new MessageFilter.PropertyFilter(
					"priority",
					new MessageFilter.EqualsValueFilter(Boolean.TRUE)
				)
			},
			null,
			null
		);

		this.recPlugin.subscribe(PrivilegedChannelManager.CH_ALERTS, prioOnly);
		this.traceMessage("[OBSERVER] subscribed to " + PrivilegedChannelManager.CH_ALERTS + " (priority==true)\n");

		// Subscribe to other channels without any filter.
		this.recPlugin.subscribe(PrivilegedChannelManager.CH_WIND, new MessageFilter(null, null, null));
		this.traceMessage("[OBSERVER] subscribed to " + PrivilegedChannelManager.CH_WIND + " (all)\n");

		this.recPlugin.subscribe(PremiumSupervisor.CH_PREMIUM, new MessageFilter(null, null, null));
		this.traceMessage("[OBSERVER] subscribed to " + PremiumSupervisor.CH_PREMIUM + " (all)\n");

		// Stay alive to receive.
		Thread.sleep(8000);

		// After manager destroys prio-alerts, accessing it should fail.
		try {
			boolean ex = this.recPlugin.channelExist(PrivilegedChannelManager.CH_ALERTS);
			this.traceMessage("[OBSERVER] channelExists(" + PrivilegedChannelManager.CH_ALERTS + ")=" + ex + "\n");
		} catch (RuntimeException e) {
			this.traceMessage("[OBSERVER] channel check exception: " + e + "\n");
		}

		Thread.sleep(1000);
	}

	protected void waitForChannel(String channel, long timeoutMs) throws InterruptedException, UnknownClientException {
		long deadline = System.currentTimeMillis() + timeoutMs;
		while (System.currentTimeMillis() < deadline) {
			try {
				if (this.regPlugin.getRegistrationServicesReference().channelExists(channel)) {
					this.traceMessage("[OBSERVER] channel appeared: " + channel + "\n");
					return;
				}
			} catch (Exception ignore) {
				// remote hiccups: ignore and retry, we're not doing a distributed systems thesis today
			}
			Thread.sleep(200);
		}
		this.traceMessage("[OBSERVER] timeout waiting for channel " + channel + "\n");
	}

	@Override
	public synchronized void finalise() throws Exception {
		try { if (this.isInstalled(REC_PLUGIN_URI + "-" + id)) this.uninstallPlugin(REC_PLUGIN_URI + "-" + id); } catch (Exception ignore) {}
		try { if (this.isInstalled(REG_PLUGIN_URI + "-" + id)) this.uninstallPlugin(REG_PLUGIN_URI + "-" + id); } catch (Exception ignore) {}
		super.finalise();
	}

	@Override
	public synchronized void shutdown() throws ComponentShutdownException {
		super.shutdown();
	}
}

package fr.sorbonne_u.cps.meteo.composants.clients_privileges;

import java.rmi.RemoteException;
import java.time.Instant;
import java.util.Hashtable;
import java.util.concurrent.atomic.AtomicInteger;

import fr.sorbonne_u.components.AbstractComponent;
import fr.sorbonne_u.components.exceptions.ComponentShutdownException;
import fr.sorbonne_u.components.utils.tests.TestScenario;
import fr.sorbonne_u.cps.pubsub.exceptions.AlreadyExistingChannelException;
import fr.sorbonne_u.cps.pubsub.exceptions.ChannelQuotaExceededException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownClientException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownIdentifierException;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageI;
import fr.sorbonne_u.cps.pubsub.interfaces.RegistrationCI.RegistrationClass;
import fr.sorbonne_u.cps.pubsub.plugins.PrivilegedClientPlugin;
import fr.sorbonne_u.cps.pubsub.plugins.PublishingPlugin;
import fr.sorbonne_u.cps.pubsub.plugins.RegistrationPlugin;
import fr.sorbonne_u.cps.pubsub.plugins.client.ReceivingPlugin;
import fr.sorbonne_u.cps.pubsub.system.Message;
import fr.sorbonne_u.exceptions.PreconditionException;
import fr.sorbonne_u.utils.aclocks.ClocksServer;

/**
 * A STANDARD privileged client that creates/destroys channels and publishes a
 * few messages to illustrate the "privileged clients" feature.
 */
public class Administrator extends AbstractComponent {
	public static final int NB_THREADS = 1;
	public static final int NB_SCHEDULABLE_THREADS = 1;
	private static final AtomicInteger COUNTER = new AtomicInteger(0);

	protected final int id = COUNTER.incrementAndGet();

	protected static final String REG_PLUGIN_URI = "admin-registration-plugin";
	protected static final String REC_PLUGIN_URI = "admin-receiving-plugin";
	protected static final String PRIV_PLUGIN_URI = "admin-privileged-plugin";

	protected RegistrationPlugin regPlugin;
	protected ReceivingPlugin recPlugin;
	protected PrivilegedClientPlugin privPlugin;

	protected TestScenario testScenario;

	// Scenario channels (fixed names so other components can wait+subscribe)
	public static final String CH_ALERTS = "prio-alerts";
	public static final String CH_WIND = "wind-fast";

	protected Administrator(int wx, int wy) throws Exception {
		super(NB_THREADS, 0);
		this.getTracer().setTitle(this.getClass().getSimpleName() + " <" + id + ">");
		this.getTracer().setRelativePosition(wx, wy);
		this.toggleTracing();
	}

	protected Administrator(String reflectionInboundPortURI, TestScenario testScenario, int wx, int wy)
			throws Exception {
		super(reflectionInboundPortURI, NB_THREADS, NB_SCHEDULABLE_THREADS);
		// Preconditions checking
		assert testScenario != null && testScenario.entityAppearsIn(getReflectionInboundPortURI())
				: new PreconditionException(
						"testScenario != null && testScenario.entityAppearsIn(" + "getReflectionInboundPortURI())");

		this.testScenario = testScenario;

		// activate the tracing facility for this component
		this.getTracer().setTitle(this.getClass().getSimpleName() + " <" + id + ">");
		this.tracer.get().setRelativePosition(wx, wy);
		this.toggleTracing();
	}

	@Override
	public synchronized void execute() throws Exception {
		// initialise the clock with the given URI, retrieving it from the
		// clock server; this must be done by the component before running the
		// test scenario
		this.initialiseClock(ClocksServer.STANDARD_INBOUNDPORT_URI, this.testScenario.getClockURI());
		// make the component execute its actions in the test scenario, a
		// capability that is defined in AbstractComponent
		this.executeTestScenario(this.testScenario);
	}
	
	public RegistrationPlugin getRegPlugin() {
		return regPlugin;
	}

	public ReceivingPlugin getRecPlugin() {
		return recPlugin;
	}

	public PrivilegedClientPlugin getPubPlugin() {
		return privPlugin;
	}

	/*
	 * @Override public synchronized void execute() throws Exception {
	 * super.execute();
	 * 
	 * // --- install plug-ins (registration + receiving) this.regPlugin = new
	 * RegistrationPlugin(); this.regPlugin.setPluginURI(REG_PLUGIN_URI + "-" + id);
	 * this.installPlugin(this.regPlugin);
	 * 
	 * this.recPlugin = new ReceivingPlugin();
	 * this.recPlugin.setPluginURI(REC_PLUGIN_URI + "-" + id);
	 * this.installPlugin(this.recPlugin);
	 * 
	 * this.regPlugin.setReceptionPortURI(this.recPlugin.getReceptionPortURI());
	 * this.recPlugin.setRegistrationServicesReference(this.regPlugin.
	 * getRegistrationServicesReference());
	 * 
	 * // handler just so we can see if something bounces back (it shouldn't)
	 * this.recPlugin.setMessageHandler((channel, msg) -> { Object p = (msg == null
	 * ? null : msg.getPayload()); this.traceMessage("[MANAGER] received on " +
	 * channel + " payload=" + String.valueOf(p) + "\n"); });
	 * 
	 * // --- register STANDARD (=> broker returns the privileged inbound URI)
	 * this.regPlugin.register(RegistrationClass.STANDARD); String brokerPrivURI =
	 * this.regPlugin.getBrokerPublishingInboundURI();
	 * this.traceMessage("[MANAGER] registered STANDARD, brokerPrivURI=" +
	 * brokerPrivURI + "\n");
	 * 
	 * // --- privileged client plug-in (admin) this.privPlugin = new
	 * PrivilegedClientPlugin(); this.privPlugin.setPluginURI(PRIV_PLUGIN_URI + "-"
	 * + id); this.privPlugin.setBrokerPrivilegedInboundURI(brokerPrivURI);
	 * this.privPlugin.setReceptionPortURI(this.recPlugin.getReceptionPortURI());
	 * this.privPlugin.setRegistrationServicesReference(this.regPlugin.
	 * getRegistrationServicesReference()); this.installPlugin(this.privPlugin);
	 * 
	 * // --- create the scenario channels createIfAbsent(CH_ALERTS);
	 * createIfAbsent(CH_WIND);
	 * 
	 * // --- quota demo (STANDARD has a quota, so we'll hit it on purpose) for (int
	 * i = 1; i <= 10; i++) { String ch = "std-extra-" + i; try {
	 * this.privPlugin.createChannel(ch); this.traceMessage("[MANAGER] created " +
	 * ch + "\n"); } catch (ChannelQuotaExceededException e) {
	 * this.traceMessage("[MANAGER] quota reached as expected when creating " + ch +
	 * ": " + e.getMessage() + "\n"); break; } }
	 * 
	 * // Let subscribers detect+subscribe. Thread.sleep(1500);
	 * 
	 * // --- publish a couple of messages with properties
	 * publishPriorityAlert("First alert (LOW)", false);
	 * publishPriorityAlert("Second alert (HIGH)", true);
	 * publishWind("Wind burst 18 m/s", 18); publishWind("Wind burst 26 m/s", 26);
	 * 
	 * Thread.sleep(1200);
	 * 
	 * // --- destroy + recreate to show quota decreases try {
	 * this.privPlugin.destroyChannel("std-extra-1");
	 * this.traceMessage("[MANAGER] destroyed std-extra-1 (quota should free up)\n"
	 * ); this.privPlugin.createChannel("std-recovery");
	 * this.traceMessage("[MANAGER] created std-recovery after freeing quota\n"); }
	 * catch (Exception e) { this.traceMessage("[MANAGER] destroy/recreate failed: "
	 * + e + "\n"); }
	 * 
	 * Thread.sleep(1200);
	 * 
	 * // --- destroy alerts channel NOW, then try publishing to show failure try {
	 * this.privPlugin.destroyChannelNow(CH_ALERTS);
	 * this.traceMessage("[MANAGER] destroyChannelNow(" + CH_ALERTS + ") done\n"); }
	 * catch (Exception e) {
	 * this.traceMessage("[MANAGER] destroyChannelNow failed: " + e + "\n"); }
	 * 
	 * try { publishPriorityAlert("This should fail (channel destroyed)", true);
	 * this.
	 * traceMessage("[MANAGER] unexpected: publish succeeded after destroyChannelNow?!\n"
	 * ); } catch (Exception e) { this.
	 * traceMessage("[MANAGER] publish failed as expected after destroyChannelNow: "
	 * + e.getMessage() + "\n"); }
	 * 
	 * Thread.sleep(2500); }
	 */

	protected void createIfAbsent(String channel) throws UnknownClientException, UnknownIdentifierException,
			AlreadyExistingChannelException, ChannelQuotaExceededException {
		try {
			if (!this.regPlugin.getRegistrationServicesReference().channelExists(channel)) {
				this.privPlugin.createChannel(channel);
				this.traceMessage("[MANAGER] created channel " + channel + "\n");
			} else {
				this.traceMessage("[MANAGER] channel already exists: " + channel + "\n");
			}
		} catch (UnknownClientException e) {
			throw e;
		} catch (AlreadyExistingChannelException e) {
			throw e;
		} catch (ChannelQuotaExceededException e) {
			throw e;
		} catch (RemoteException e) {
			throw new RuntimeException(e);
		}
	}

	protected void publishPriorityAlert(String text, boolean high) throws Exception {
		Hashtable<String, java.io.Serializable> props = new Hashtable<>();
		props.put("kind", "alert");
		props.put("priority", Boolean.valueOf(high));
		MessageI msg = new Message(text, props, Instant.now());
		this.traceMessage("[MANAGER] publish on " + CH_ALERTS + " priority=" + high + " text=" + text + "\n");
		this.privPlugin.getPrivilegedClientServicesReference().publish(this.recPlugin.getReceptionPortURI(), CH_ALERTS,
				msg);
	}

	protected void publishWind(String text, int speed) throws Exception {
		Hashtable<String, java.io.Serializable> props = new Hashtable<>();
		props.put("kind", "wind");
		props.put("speed", Integer.valueOf(speed));
		MessageI msg = new Message(text, props, Instant.now());
		this.traceMessage("[MANAGER] publish on " + CH_WIND + " speed=" + speed + " text=" + text + "\n");
		this.privPlugin.getPrivilegedClientServicesReference().publish(this.recPlugin.getReceptionPortURI(), CH_WIND,
				msg);
	}

	@Override
	public synchronized void finalise() throws Exception {
		try {
			if (this.isInstalled(PRIV_PLUGIN_URI + "-" + id))
				this.uninstallPlugin(PRIV_PLUGIN_URI + "-" + id);
		} catch (Exception ignore) {
		}
		try {
			if (this.isInstalled(REC_PLUGIN_URI + "-" + id))
				this.uninstallPlugin(REC_PLUGIN_URI + "-" + id);
		} catch (Exception ignore) {
		}
		try {
			if (this.isInstalled(REG_PLUGIN_URI + "-" + id))
				this.uninstallPlugin(REG_PLUGIN_URI + "-" + id);
		} catch (Exception ignore) {
		}
		super.finalise();
	}

	@Override
	public synchronized void shutdown() throws ComponentShutdownException {
		super.shutdown();
	}
}

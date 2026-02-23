package fr.sorbonne_u.cps.meteo.composants.clients_privileges;

import java.time.Instant;
import java.util.Hashtable;
import java.util.concurrent.atomic.AtomicInteger;

import fr.sorbonne_u.components.AbstractComponent;
import fr.sorbonne_u.components.exceptions.ComponentShutdownException;
import fr.sorbonne_u.components.utils.tests.TestScenario;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageI;
import fr.sorbonne_u.cps.pubsub.plugins.PrivilegedClientPlugin;
import fr.sorbonne_u.cps.pubsub.plugins.RegistrationPlugin;
import fr.sorbonne_u.cps.pubsub.plugins.client.ReceivingPlugin;
import fr.sorbonne_u.cps.pubsub.system.Message;
import fr.sorbonne_u.exceptions.PreconditionException;
import fr.sorbonne_u.utils.aclocks.ClocksServer;

/**
 * A PREMIUM privileged client used to test:
 * - attempting to destroy a channel created by another client
 * - downgrading from PREMIUM to FREE (loss of admin rights)
 */
public class Manager extends AbstractComponent {
	public static final int NB_THREADS = 1;
	public static final int NB_SCHEDULABLE_THREADS = 1;
	/*
		 On cas de plusieurs manager pour éviter d'avoir les mêmes uri
		 des plugin(s) on ajoute à la fin un ID
	*/
	private static final AtomicInteger COUNTER = new AtomicInteger(0);
	protected final int id = COUNTER.incrementAndGet();
	
	/*
		 On cas de plusieurs manager on ajoute un numéro de création
		 pour le passer au nom de la fenêtre 
	*/
	private static final AtomicInteger compteur = new AtomicInteger(0);

	protected static final String REG_PLUGIN_URI = "manager-registration-plugin";
	protected static final String REC_PLUGIN_URI = "manager-receiving-plugin";
	protected static final String PRIV_PLUGIN_URI = "manager-privileged-plugin";

	public static final String CH_MANAGER = "standard-admin";

	protected RegistrationPlugin regPlugin;
	protected ReceivingPlugin recPlugin;
	protected PrivilegedClientPlugin privPlugin;
	protected TestScenario testScenario;

	protected Manager(int wx, int wy) throws Exception {
		super(NB_THREADS, NB_SCHEDULABLE_THREADS);
		this.getTracer().setTitle(this.getClass().getSimpleName() + " <" + id + ">");
		this.getTracer().setRelativePosition(wx, wy);
		this.toggleTracing();
	}
	
	protected Manager(String reflectionInboundPortURI, TestScenario testScenario, int wx, int wy) throws Exception{
		super(reflectionInboundPortURI, NB_THREADS, NB_SCHEDULABLE_THREADS);

		// Preconditions checking
		assert	testScenario != null && testScenario.entityAppearsIn(
												getReflectionInboundPortURI()) :
				new PreconditionException(
						"testScenario != null && testScenario.entityAppearsIn("
						+ "getReflectionInboundPortURI())");

		this.testScenario = testScenario;

		// activate the tracing facility for this component
		this.getTracer().setTitle(this.getClass().getSimpleName() + " <" + getNextValue() + ">");
		this.getTracer().setRelativePosition(wx, wy);
		this.toggleTracing();
	}
	
	private int getNextValue() {
		return compteur.incrementAndGet();
	}
	
	protected RegistrationPlugin getRegistrationPluginReference() {
		return this.regPlugin;
	}
	
	protected ReceivingPlugin getReceivingPluginReference() {
		return this.recPlugin;
	}
	
	protected PrivilegedClientPlugin getPrivilegedPluginReference() {
		return this.privPlugin;
	}

	@Override
	public synchronized void execute() throws Exception {
		// initialise the clock with the given URI, retrieving it from the
		// clock server; this must be done by the component before running the 
		// test scenario
		this.initialiseClock(
				ClocksServer.STANDARD_INBOUNDPORT_URI,
				this.testScenario.getClockURI());
		// make the component execute its actions in the test scenario, a
		// capability that is defined in AbstractComponent
		this.executeTestScenario(this.testScenario);
	}

	/*@Override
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
			this.traceMessage("[PREMIUM] attempting to destroy channel " + Administrator.CH_WIND + "\n");
			this.privPlugin.destroyChannel(Administrator.CH_WIND);
			this.traceMessage("[PREMIUM] unexpected: destroy succeeded?!\n");
		} catch (Exception e) {
			this.traceMessage("[PREMIUM] destroy rejected as expected: " + e.getMessage() + "\n");
		}

		// Create its own premium channel.
		try {
			this.privPlugin.createChannel(CH_MANAGER);
			this.traceMessage("[PREMIUM] created " + CH_MANAGER + "\n");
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
	}*/

	protected void publishStatus(String text, boolean ok) throws Exception {
		Hashtable<String, java.io.Serializable> props = new Hashtable<>();
		props.put("kind", "status");
		props.put("ok", Boolean.valueOf(ok));
		MessageI msg = new Message(text, props, Instant.now());
		this.traceMessage("[PREMIUM] publish on " + CH_MANAGER + " ok=" + ok + " text=" + text + "\n");
		this.privPlugin.getPrivilegedClientServicesReference().publish(
				this.recPlugin.getReceptionPortURI(), CH_MANAGER, msg);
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

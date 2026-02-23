package fr.sorbonne_u.cps.meteo.composants.meteo_station;

import java.time.Instant;
import java.util.Hashtable;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;

import fr.sorbonne_u.components.AbstractComponent;
import fr.sorbonne_u.components.exceptions.ComponentShutdownException;
import fr.sorbonne_u.exceptions.PreconditionException;
import fr.sorbonne_u.components.utils.tests.TestScenario;
import fr.sorbonne_u.cps.meteo.interfaces.PositionI;
import fr.sorbonne_u.cps.meteo.interfaces.WindDataI;
import fr.sorbonne_u.cps.meteo.system.Position;
import fr.sorbonne_u.cps.meteo.system.WindData;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageI;
import fr.sorbonne_u.cps.pubsub.interfaces.RegistrationCI.RegistrationClass;
import fr.sorbonne_u.cps.pubsub.plugins.PublishingPlugin;
import fr.sorbonne_u.cps.pubsub.plugins.RegistrationPlugin;
import fr.sorbonne_u.cps.pubsub.plugins.client.ReceivingPlugin;
import fr.sorbonne_u.cps.pubsub.system.Message;
import fr.sorbonne_u.utils.aclocks.ClocksServer;

/**
 * MeteoStation periodically publishes wind data to the broker.
 *
 * Refactor "with plug-ins".
 */
public class MeteoStation extends AbstractComponent {
	public static final int NB_THREADS = 1;
	public static final int NB_SCHEDULABLE_THREADS = 1;
	private static final AtomicInteger compteur = new AtomicInteger(0);

	protected static final String REG_PLUGIN_URI = "meteo-station-registration-plugin";
	protected static final String REC_PLUGIN_URI = "meteo-station-receiving-plugin";
	protected static final String PUB_PLUGIN_URI = "meteo-station-publication-plugin";

	private int getNextValue() {
		return compteur.incrementAndGet();
	}

	protected final Random rng = new Random();
	protected final PositionI stationPosition;

	protected RegistrationPlugin regPlugin;
	protected ReceivingPlugin receivingPlugin;
	protected PublishingPlugin pubPlugin;

	protected TestScenario testScenario;

	protected MeteoStation(int wx, int wy) throws Exception {
		super(NB_THREADS, NB_SCHEDULABLE_THREADS);
		this.getTracer().setTitle(this.getClass().getSimpleName() + " <" + getNextValue() + ">");
		this.getTracer().setRelativePosition(wx, wy);
		this.toggleTracing();
		// Position fixe par station (assert non-null dans WindData)
		this.stationPosition = new Position(rng.nextInt(1000), rng.nextInt(1000));
	}

	protected MeteoStation(String reflectionInboundPortURI, TestScenario testScenario, int wx, int wy) {
		super(reflectionInboundPortURI, NB_THREADS, NB_SCHEDULABLE_THREADS);

		// Preconditions checking
		assert testScenario != null && testScenario.entityAppearsIn(getReflectionInboundPortURI())
				: new PreconditionException(
						"testScenario != null && testScenario.entityAppearsIn(" + "getReflectionInboundPortURI())");

		this.testScenario = testScenario;

		// activate the tracing facility for this component
		this.getTracer().setTitle(this.getClass().getSimpleName() + " <" + getNextValue() + ">");
		this.tracer.get().setRelativePosition(wx, wy);
		this.toggleTracing();
		this.stationPosition = new Position(rng.nextInt(1000), rng.nextInt(1000));
	}

	public RegistrationPlugin getRegPlugin() {
		return regPlugin;
	}

	public ReceivingPlugin getReceivingPlugin() {
		return receivingPlugin;
	}

	public PublishingPlugin getPubPlugin() {
		return pubPlugin;
	}

	private WindDataI generateWindData() {
		// WindDataI dans ce projet = vecteur (x,y) + position.
		// On génère une force et un angle, puis on convertit en composantes.
		double speed = 5.0 + rng.nextDouble() * 25.0; // norme
		double directionDeg = rng.nextDouble() * 360.0; // angle
		double theta = Math.toRadians(directionDeg);
		double x = speed * Math.cos(theta);
		double y = speed * Math.sin(theta);
		return new WindData(this.stationPosition, x, y);
	}

	@Override
	public void execute() throws Exception {
		// initialise the clock with the given URI, retrieving it from the
		// clock server; this must be done by the component before running the
		// test scenario
		this.initialiseClock(ClocksServer.STANDARD_INBOUNDPORT_URI, this.testScenario.getClockURI());
		// make the component execute its actions in the test scenario, a
		// capability that is defined in AbstractComponent
		this.executeTestScenario(this.testScenario);
	}

	/*
	 * @Override public synchronized void execute() throws Exception {
	 * super.execute();
	 * 
	 * // 1) Install Registration and Receiving plug-ins. this.regPlugin = new
	 * RegistrationPlugin(); this.regPlugin.setPluginURI(REG_PLUGIN_URI);
	 * this.installPlugin(this.regPlugin);
	 * 
	 * this.receivingPlugin = new ReceivingPlugin();
	 * this.receivingPlugin.setPluginURI(REC_PLUGIN_URI);
	 * this.installPlugin(this.receivingPlugin);
	 * this.traceMessage("MeteoStation init. receivingInURI=" +
	 * this.receivingPlugin.getReceivingInboundPortURI() + "\n");
	 * 
	 * this.regPlugin.setReceptionPortURI(this.receivingPlugin.getReceptionPortURI()
	 * ); this.receivingPlugin.setRegistrationServicesReference(this.regPlugin.
	 * getRegistrationServicesReference());
	 * 
	 * // 2) Register. this.regPlugin.register(RegistrationClass.FREE); String
	 * brokerPubURI = this.regPlugin.getBrokerPublishingInboundURI();
	 * this.traceMessage("MeteoStation registered. brokerPublishingURI=" +
	 * brokerPubURI + "\n");
	 * 
	 * // 3) Publication plug-in. this.pubPlugin = new PublishingPlugin();
	 * this.pubPlugin.setPluginURI(PUB_PLUGIN_URI);
	 * this.pubPlugin.setBrokerPublishingInboundURI(brokerPubURI);
	 * this.pubPlugin.setReceptionPortURI(this.receivingPlugin.getReceptionPortURI()
	 * ); this.pubPlugin.setRegistrationServicesReference(this.regPlugin.
	 * getRegistrationServicesReference()); this.installPlugin(this.pubPlugin);
	 * this.traceMessage("MeteoStation connected to broker publishing port.\n");
	 * 
	 * // Wait so subscribers can register+subscribe first. Thread.sleep(1500);
	 * 
	 * // 4) Publish a few wind data messages on channel0. for (int i = 0; i < 3;
	 * i++) { WindDataI data = generateWindData(); Hashtable<String,
	 * java.io.Serializable> props = new Hashtable<>(); props.put("kind", "wind");
	 * MessageI msg = new Message((java.io.Serializable) data, props,
	 * Instant.now());
	 * this.traceMessage("MeteoStation publishing wind data on channel0 force=" +
	 * data.force() + "\n"); this.pubPlugin.publish("channel0", msg);
	 * Thread.sleep(700); }
	 * 
	 * Thread.sleep(1000); }
	 */

	@Override
	public synchronized void finalise() throws Exception {
		try {
			if (this.isInstalled(PUB_PLUGIN_URI))
				this.uninstallPlugin(PUB_PLUGIN_URI);
		} catch (Exception ignore) {
		}
		try {
			if (this.isInstalled(REC_PLUGIN_URI))
				this.uninstallPlugin(REC_PLUGIN_URI);
		} catch (Exception ignore) {
		}
		try {
			if (this.isInstalled(REG_PLUGIN_URI))
				this.uninstallPlugin(REG_PLUGIN_URI);
		} catch (Exception ignore) {
		}
		super.finalise();
	}

	@Override
	public synchronized void shutdown() throws ComponentShutdownException {
		super.shutdown();
	}
}

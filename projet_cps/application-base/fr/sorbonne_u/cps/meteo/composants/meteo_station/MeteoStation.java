package fr.sorbonne_u.cps.meteo.composants.meteo_station;

import java.time.Instant;
import java.util.Hashtable;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;

import fr.sorbonne_u.components.AbstractComponent;
import fr.sorbonne_u.components.exceptions.ComponentShutdownException;
import fr.sorbonne_u.components.utils.tests.TestScenario;
import fr.sorbonne_u.cps.meteo.interfaces.PositionI;
import fr.sorbonne_u.cps.meteo.interfaces.WindDataI;
import fr.sorbonne_u.cps.meteo.system.Position;
import fr.sorbonne_u.cps.meteo.system.WindData;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownChannelException;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageI;
import fr.sorbonne_u.cps.pubsub.interfaces.RegistrationCI.RegistrationClass;
import fr.sorbonne_u.cps.pubsub.plugins.PublishingPlugin;
import fr.sorbonne_u.cps.pubsub.plugins.RegistrationPlugin;
import fr.sorbonne_u.cps.pubsub.plugins.client.ReceivingPlugin;
import fr.sorbonne_u.cps.pubsub.system.Message;
import fr.sorbonne_u.utils.aclocks.ClocksServer;

/**
 * MeteoStation publie des données de vent. Version compatible tests temporisés
 * (TestScenario) sans créer de classe "Timed*".
 */
public class MeteoStation extends AbstractComponent {
	public static final int NB_THREADS = 1;
	public static final int NB_SCHEDULABLE_THREADS = 1;

	private static final AtomicInteger compteur = new AtomicInteger(0);

	protected static final String REG_PLUGIN_URI = "meteo-station-registration-plugin";
	protected static final String REC_PLUGIN_URI = "meteo-station-receiving-plugin";
	protected static final String PUB_PLUGIN_URI = "meteo-station-publication-plugin";

	private int getNextValue() { return compteur.incrementAndGet(); }

	protected final Random rng = new Random();
	protected final PositionI stationPosition;

	protected final TestScenario testScenario;         
	protected final String stationId;
	protected final String region;
	protected final String windChannel;

	protected RegistrationPlugin regPlugin;
	protected ReceivingPlugin receivingPlugin;
	protected PublishingPlugin pubPlugin;


	// constructeur "classique" existant
	protected MeteoStation(int wx, int wy) throws Exception {
		super(NB_THREADS, 0);
		this.testScenario = null;
		this.stationId = "S-" + getNextValue();
		this.region = "GENERIC";
		this.windChannel = "channel0";

		this.getTracer().setTitle(this.getClass().getSimpleName() + " <" + stationId + ">" );
		this.getTracer().setRelativePosition(wx, wy);
		this.toggleTracing();
		this.stationPosition = new Position(rng.nextInt(1000), rng.nextInt(1000));
	}

	// constructeur pour tests temporisés (avec URI + scénario)
	protected MeteoStation(
			String reflectionInboundPortURI,
			TestScenario testScenario,
			String stationId,
			String region,
			String windChannel,
			int wx,
			int wy) throws Exception
	{
		super(reflectionInboundPortURI, NB_THREADS, NB_SCHEDULABLE_THREADS);
		this.testScenario = testScenario;
		this.stationId = stationId;
		this.region = region;
		this.windChannel = windChannel;

		this.getTracer().setTitle(this.getClass().getSimpleName() + " <" + stationId + "> " + reflectionInboundPortURI);
		this.getTracer().setRelativePosition(wx, wy);
		this.toggleTracing();
		this.stationPosition = new Position(rng.nextInt(1000), rng.nextInt(1000));
	}

	// -------------------- Helpers --------------------

	private WindDataI generateWindData() {
		double speed = 5.0 + rng.nextDouble() * 25.0;
		double directionDeg = rng.nextDouble() * 360.0;
		double theta = Math.toRadians(directionDeg);
		double x = speed * Math.cos(theta);
		double y = speed * Math.sin(theta);
		return new WindData(this.stationPosition, x, y);
	}

	private void installBasePluginsIfNeeded() throws Exception {
		if (this.regPlugin == null) {
			this.regPlugin = new RegistrationPlugin();
			this.regPlugin.setPluginURI(REG_PLUGIN_URI);
			this.installPlugin(this.regPlugin);
		}
		if (this.receivingPlugin == null) {
			this.receivingPlugin = new ReceivingPlugin();
			this.receivingPlugin.setPluginURI(REC_PLUGIN_URI);
			this.installPlugin(this.receivingPlugin);
		}
		this.regPlugin.setReceptionPortURI(this.receivingPlugin.getReceptionPortURI());
		this.receivingPlugin.setRegistrationServicesReference(this.regPlugin.getRegistrationServicesReference());
	}

	// -------------------- Life cycle --------------------

	@Override
	public synchronized void execute() throws Exception {
		super.execute();

		installBasePluginsIfNeeded();

		// Mode temporisé
		if (this.testScenario != null) {
			this.initialiseClock(ClocksServer.STANDARD_INBOUNDPORT_URI, this.testScenario.getClockURI());
			this.executeTestScenario(this.testScenario);
			return;
		}

		// Mode classique (ancien scénario)
		this.regPlugin.register(RegistrationClass.FREE);
		String brokerPubURI = this.regPlugin.getBrokerPublishingInboundURI();
		this.traceMessage("MeteoStation registered. brokerPublishingURI=" + brokerPubURI + "\n");

		this.pubPlugin = new PublishingPlugin();
		this.pubPlugin.setPluginURI(PUB_PLUGIN_URI);
		this.pubPlugin.setBrokerPublishingInboundURI(brokerPubURI);
		this.pubPlugin.setReceptionPortURI(this.receivingPlugin.getReceptionPortURI());
		this.pubPlugin.setRegistrationServicesReference(this.regPlugin.getRegistrationServicesReference());
		this.installPlugin(this.pubPlugin);

		Thread.sleep(1500);

		for (int i = 0; i < 3; i++) {
			WindDataI data = generateWindData();
			Hashtable<String, java.io.Serializable> props = new Hashtable<>();
			props.put("kind", "wind");
			props.put("stationId", this.stationId);
			props.put("region", this.region);
			props.put("windSpeed", Double.valueOf(data.force()));
			props.put("directionDeg", Double.valueOf(0.0));
			props.put("gust", Double.valueOf(data.force()));
			MessageI msg = new Message((java.io.Serializable) data, props, Instant.now());
			this.traceMessage("MeteoStation publishing wind data on " + this.windChannel + " force=" + data.force() + "\n");
			this.pubPlugin.publish(this.windChannel, msg);
			Thread.sleep(700);
		}
		Thread.sleep(1000);
	}

	// -------------------- Test actions --------------------

	public void doRegisterFree() {
		try {
			this.regPlugin.register(RegistrationClass.FREE);
			this.traceMessage("[" + stationId + "] registered FREE, brokerPubURI=" + this.regPlugin.getBrokerPublishingInboundURI() + "\n");
		} catch (Exception e) {
			this.traceMessage("[" + stationId + "] register FREE failed: " + e + "\n");
		}
	}

	public void doInstallPublishingPlugin() {
		try {
			String brokerPubURI = this.regPlugin.getBrokerPublishingInboundURI();
			this.pubPlugin = new PublishingPlugin();
			this.pubPlugin.setPluginURI(PUB_PLUGIN_URI);
			this.pubPlugin.setBrokerPublishingInboundURI(brokerPubURI);
			this.pubPlugin.setReceptionPortURI(this.receivingPlugin.getReceptionPortURI());
			this.pubPlugin.setRegistrationServicesReference(this.regPlugin.getRegistrationServicesReference());
			this.installPlugin(this.pubPlugin);
			this.traceMessage("[" + stationId + "] PublishingPlugin installed (channel=" + windChannel + ").\n");
		} catch (Exception e) {
			this.traceMessage("[" + stationId + "] install PublishingPlugin failed: " + e + "\n");
		}
	}

	public void doPublishWind(double windSpeed, double directionDeg, double gust) {
		try {
			double theta = Math.toRadians(directionDeg);
			double x = windSpeed * Math.cos(theta);
			double y = windSpeed * Math.sin(theta);
			WindDataI data = new WindData(this.stationPosition, x, y);

			Hashtable<String, java.io.Serializable> props = new Hashtable<>();
			props.put("kind", "wind");
			props.put("stationId", this.stationId);
			props.put("region", this.region);
			props.put("windSpeed", Double.valueOf(windSpeed));
			props.put("directionDeg", Double.valueOf(directionDeg));
			props.put("gust", Double.valueOf(gust));

			MessageI msg = new Message((java.io.Serializable) data, props, Instant.now());

			this.traceMessage("[" + stationId + "] publish wind on " + windChannel
					+ " speed=" + windSpeed + " dir=" + directionDeg + " gust=" + gust + "\n");

			this.pubPlugin.publish(this.windChannel, msg);
		} catch (UnknownChannelException e) {
			this.traceMessage("[" + stationId + "] publish refused (UnknownChannel): " + windChannel + "\n");
		} catch (Exception e) {
			this.traceMessage("[" + stationId + "] publish failed: " + e + "\n");
		}
	}

	@Override
	public synchronized void finalise() throws Exception {
		try { if (this.isInstalled(PUB_PLUGIN_URI)) this.uninstallPlugin(PUB_PLUGIN_URI); } catch (Exception ignore) {}
		try { if (this.isInstalled(REC_PLUGIN_URI)) this.uninstallPlugin(REC_PLUGIN_URI); } catch (Exception ignore) {}
		try { if (this.isInstalled(REG_PLUGIN_URI)) this.uninstallPlugin(REG_PLUGIN_URI); } catch (Exception ignore) {}
		super.finalise();
	}

	@Override
	public synchronized void shutdown() throws ComponentShutdownException {
		super.shutdown();
	}
}
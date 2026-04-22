package fr.sorbonne_u.cps.meteo.composants.meteo_station;

import java.io.Serializable;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Hashtable;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;

import fr.sorbonne_u.components.AbstractComponent;
import fr.sorbonne_u.components.annotations.OfferedInterfaces;
import fr.sorbonne_u.components.exceptions.ComponentShutdownException;
import fr.sorbonne_u.components.interfaces.OfferedCI;
import fr.sorbonne_u.components.tasks_management.connection.AbnormalTerminationNotificationInboundPort;
import fr.sorbonne_u.components.tasks_management.interfaces.AbnormalTerminationNotificationCI;
import fr.sorbonne_u.components.tasks_management.interfaces.AbnormalTerminationNotificationImplI;
import fr.sorbonne_u.components.utils.tests.TestScenario;
import fr.sorbonne_u.cps.meteo.interfaces.PositionI;
import fr.sorbonne_u.cps.meteo.interfaces.WindDataI;
import fr.sorbonne_u.cps.meteo.system.Position;
import fr.sorbonne_u.cps.meteo.system.MeteoMessageProperties;
import fr.sorbonne_u.cps.meteo.system.WindData;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownChannelException;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageI;
import fr.sorbonne_u.cps.pubsub.interfaces.RegistrationCI.RegistrationClass;
import fr.sorbonne_u.cps.pubsub.plugins.PublishingPlugin;
import fr.sorbonne_u.cps.pubsub.plugins.RegistrationPlugin;
import fr.sorbonne_u.cps.pubsub.plugins.client.ReceivingPlugin;
import fr.sorbonne_u.cps.pubsub.system.distributed.DistributedBrokerPortURIs;
import fr.sorbonne_u.cps.pubsub.system.Message;
import fr.sorbonne_u.utils.aclocks.ClocksServer;

@OfferedInterfaces(offered = { AbnormalTerminationNotificationCI.class })
public class MeteoStation extends AbstractComponent implements AbnormalTerminationNotificationImplI {
	public static final int NB_THREADS = 2;
	public static final int NB_SCHEDULABLE_THREADS = 2;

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
	protected final AbnormalTerminationNotificationInboundPort notificationInboundPort;

	protected MeteoStation(int wx, int wy) throws Exception {
		super(NB_THREADS, 0);
		this.testScenario = null;
		this.stationId = "S-" + getNextValue();
		this.region = "GENERIC";
		this.windChannel = "channel0";
		this.stationPosition = new Position(rng.nextInt(1000), rng.nextInt(1000));
		this.notificationInboundPort = new AbnormalTerminationNotificationInboundPort(this);
		this.notificationInboundPort.publishPort();

		this.getTracer().setTitle(this.getClass().getSimpleName() + " <" + stationId + ">");
		this.getTracer().setRelativePosition(wx, wy);
		this.toggleTracing();
	}

	protected MeteoStation(String reflectionInboundPortURI, TestScenario testScenario, String stationId, String region,
			String windChannel, int wx, int wy) throws Exception {
		super(reflectionInboundPortURI, NB_THREADS, NB_SCHEDULABLE_THREADS);
		this.testScenario = testScenario;
		this.stationId = stationId;
		this.region = region;
		this.windChannel = windChannel;
		this.stationPosition = new Position(rng.nextInt(1000), rng.nextInt(1000));
		this.notificationInboundPort = new AbnormalTerminationNotificationInboundPort(this);
		this.notificationInboundPort.publishPort();

		this.getTracer().setTitle(this.getClass().getSimpleName() + " <" + stationId + "> " + reflectionInboundPortURI);
		this.getTracer().setRelativePosition(wx, wy);
		this.toggleTracing();
	}

	private WindDataI generateWindData() {
		double speed = 5.0 + rng.nextDouble() * 25.0;
		double directionDeg = rng.nextDouble() * 360.0;
		double theta = Math.toRadians(directionDeg);
		double x = speed * Math.cos(theta);
		double y = speed * Math.sin(theta);
		return new WindData(this.stationPosition, x, y);
	}

	private MessageI makeWindMessage(double windSpeed, double directionDeg, double gust) {
		double theta = Math.toRadians(directionDeg);
		double x = windSpeed * Math.cos(theta);
		double y = windSpeed * Math.sin(theta);
		WindDataI data = new WindData(this.stationPosition, x, y);

		Hashtable<String, java.io.Serializable> props = new Hashtable<String, java.io.Serializable>();
		props.put(MeteoMessageProperties.KIND, MeteoMessageProperties.WIND_KIND);
		props.put(MeteoMessageProperties.STATION_ID, this.stationId);
		props.put(MeteoMessageProperties.REGION, this.region);
		props.put(MeteoMessageProperties.WIND_SPEED, Double.valueOf(windSpeed));
		props.put(MeteoMessageProperties.DIRECTION_DEG, Double.valueOf(directionDeg));
		props.put(MeteoMessageProperties.GUST, Double.valueOf(gust));

		return new Message((java.io.Serializable) data, props, Instant.now());
	}

	private void installBasePluginsIfNeeded() throws Exception {
		if (this.regPlugin == null) {
			this.regPlugin = new RegistrationPlugin();
			this.regPlugin.setBrokerRegistrationInboundURI(DistributedBrokerPortURIs.localRegistrationPortURI());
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

	@Override
	public synchronized void execute() throws Exception {
		super.execute();
		installBasePluginsIfNeeded();

		if (this.testScenario != null) {
			this.initialiseClock(ClocksServer.STANDARD_INBOUNDPORT_URI, this.testScenario.getClockURI());
			this.executeTestScenario(this.testScenario);
			return;
		}

		this.regPlugin.register(RegistrationClass.FREE);
		String brokerPubURI = this.regPlugin.getBrokerPublishingInboundURI();
		this.traceMessage("MeteoStation registered. brokerPublishingURI=" + brokerPubURI + "\n");

		this.pubPlugin = new PublishingPlugin();
		this.pubPlugin.setPluginURI(PUB_PLUGIN_URI);
		this.pubPlugin.setBrokerPublishingInboundURI(brokerPubURI);
		this.pubPlugin.setReceptionPortURI(this.receivingPlugin.getReceptionPortURI());
		this.pubPlugin.setRegistrationServicesReference(this.regPlugin.getRegistrationServicesReference());
		this.pubPlugin.setAbnormalTerminationNotificationInboundPortURI(this.notificationInboundPort.getPortURI());
		this.installPlugin(this.pubPlugin);

		Thread.sleep(1500);

		for (int i = 0; i < 3; i++) {
			WindDataI data = generateWindData();
			Hashtable<String, java.io.Serializable> props = new Hashtable<String, java.io.Serializable>();
			props.put(MeteoMessageProperties.KIND, MeteoMessageProperties.WIND_KIND);
			props.put(MeteoMessageProperties.STATION_ID, this.stationId);
			props.put(MeteoMessageProperties.REGION, this.region);
			props.put(MeteoMessageProperties.WIND_SPEED, Double.valueOf(data.force()));
			props.put(MeteoMessageProperties.DIRECTION_DEG, Double.valueOf(0.0));
			props.put(MeteoMessageProperties.GUST, Double.valueOf(data.force()));
			MessageI msg = new Message((java.io.Serializable) data, props, Instant.now());
			this.traceMessage("MeteoStation publishing wind data on " + this.windChannel + " force=" + data.force() + "\n");
			this.pubPlugin.publish(this.windChannel, msg);
			Thread.sleep(700);
		}
		Thread.sleep(1000);
	}

	public void doRegisterFree() {
		try {
			this.regPlugin.register(RegistrationClass.FREE);
			this.traceMessage("[" + stationId + "] registered FREE, brokerPubURI="
					+ this.regPlugin.getBrokerPublishingInboundURI() + "\n");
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
			this.pubPlugin.setAbnormalTerminationNotificationInboundPortURI(this.notificationInboundPort.getPortURI());
			this.installPlugin(this.pubPlugin);
			this.traceMessage("[" + stationId + "] PublishingPlugin installed (channel=" + windChannel + ")");
		} catch (Exception e) {
			this.traceMessage("[" + stationId + "] install PublishingPlugin failed: " + e + "\n");
		}
	}

	public void doPublishWind(double windSpeed, double directionDeg, double gust) {
		try {
			MessageI msg = makeWindMessage(windSpeed, directionDeg, gust);
			this.traceMessage("[" + stationId + "] publish wind on " + windChannel + " speed=" + windSpeed + " dir="
					+ directionDeg + " gust=" + gust + "\n");
			this.pubPlugin.publish(this.windChannel, msg);
		} catch (UnknownChannelException e) {
			this.traceMessage("[" + stationId + "] publish refused (UnknownChannel): " + windChannel + "\n");
		} catch (Exception e) {
			this.traceMessage("[" + stationId + "] publish failed: " + e + "\n");
		}
	}

	public void doPublishBurst(double[][] values) {
		try {
			ArrayList<MessageI> messages = new ArrayList<MessageI>();
			for (double[] v : values) {
				if (v != null && v.length >= 3) {
					messages.add(makeWindMessage(v[0], v[1], v[2]));
				}
			}
			this.traceMessage("[" + stationId + "] publish BURST on " + windChannel + " size=" + messages.size() + "\n");
			this.pubPlugin.publish(this.windChannel, messages);
		} catch (UnknownChannelException e) {
			this.traceMessage("[" + stationId + "] burst refused (UnknownChannel): " + windChannel + "\n");
		} catch (Exception e) {
			this.traceMessage("[" + stationId + "] burst publish failed: " + e + "\n");
		}
	}

	public void doAsyncPublishBurstAndNotify(double[][] values) {
		try {
			ArrayList<MessageI> messages = new ArrayList<MessageI>();
			for (double[] v : values) {
				if (v != null && v.length >= 3) {
					messages.add(makeWindMessage(v[0], v[1], v[2]));
				}
			}
			this.traceMessage("[" + stationId + "] async publish+notify BURST on " + windChannel + " size=" + messages.size() + "\n");
			this.pubPlugin.asyncPublishAndNotify(this.windChannel, messages);
		} catch (Exception e) {
			this.traceMessage("[" + stationId + "] async burst publish call failed locally: " + e + "\n");
		}
	}

	@Override
	public void notifyAbnormalTermination(
			Class<? extends OfferedCI> offeredInterface,
			String inboundPortURI,
			String serviceName,
			Serializable[] actualParameters,
			Throwable t) throws Exception {
		this.traceMessage("[" + stationId + "] abnormal termination notified by " + serviceName + ": " + t + "\n");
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
		try {
			if (this.notificationInboundPort != null && this.notificationInboundPort.isPublished()) {
				this.notificationInboundPort.unpublishPort();
			}
		} catch (Exception e) {
			throw new ComponentShutdownException(e);
		}
		super.shutdown();
	}

	
	public void asyncReceiveFromBroker(String channel, MessageI message) {
		this.traceMessage("[ASYNC-IN] owner=" + this.getClass().getSimpleName()
				+ " channel=" + channel + " one message\n");
		if (this.receivingPlugin == null) {
			this.traceMessage("[ASYNC-IN] receivingPlugin == null, message dropped on channel " + channel + "\n");
			return;
		}
		this.receivingPlugin.receive(channel, message);
	}

	public void asyncReceiveFromBroker(String channel, MessageI[] messages) {
		int n = messages == null ? 0 : messages.length;
		this.traceMessage("[ASYNC-IN] owner=" + this.getClass().getSimpleName()
				+ " channel=" + channel + " batch=" + n + "\n");
		if (this.receivingPlugin == null) {
			this.traceMessage("[ASYNC-IN] receivingPlugin == null, batch dropped on channel " + channel + "\n");
			return;
		}
		this.receivingPlugin.receive(channel, messages);
	}

}

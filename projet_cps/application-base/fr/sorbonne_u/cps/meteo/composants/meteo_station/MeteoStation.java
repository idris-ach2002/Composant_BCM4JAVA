package fr.sorbonne_u.cps.meteo.composants.meteo_station;

import java.io.Serializable;
import java.time.Instant;
import java.util.ArrayList;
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
import fr.sorbonne_u.cps.meteo.system.MeteoRegion;
import fr.sorbonne_u.cps.meteo.system.Position;
import fr.sorbonne_u.cps.meteo.system.StationIdentifier;
import fr.sorbonne_u.cps.meteo.system.WindObservationMessage;
import fr.sorbonne_u.cps.meteo.system.WindObservationSample;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownChannelException;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageI;
import fr.sorbonne_u.cps.pubsub.interfaces.RegistrationCI.RegistrationClass;
import fr.sorbonne_u.cps.pubsub.plugins.PublishingPlugin;
import fr.sorbonne_u.cps.pubsub.plugins.RegistrationPlugin;
import fr.sorbonne_u.cps.pubsub.plugins.client.ReceivingPlugin;
import fr.sorbonne_u.cps.pubsub.system.distributed.DistributedBrokerPortURIs;
import fr.sorbonne_u.utils.aclocks.ClocksServer;

@OfferedInterfaces(offered = { AbnormalTerminationNotificationCI.class })
public class MeteoStation extends AbstractComponent implements AbnormalTerminationNotificationImplI {
	public static final int NB_THREADS = 2;
	public static final int NB_SCHEDULABLE_THREADS = 2;

	private static final AtomicInteger COUNTER = new AtomicInteger(0);

	protected static final String REG_PLUGIN_URI = "meteo-station-registration-plugin";
	protected static final String REC_PLUGIN_URI = "meteo-station-receiving-plugin";
	protected static final String PUB_PLUGIN_URI = "meteo-station-publication-plugin";

	protected final PositionI stationPosition;
	protected final TestScenario testScenario;
	protected final StationIdentifier stationId;
	protected final MeteoRegion region;
	protected final String windChannel;

	protected RegistrationPlugin regPlugin;
	protected ReceivingPlugin receivingPlugin;
	protected PublishingPlugin pubPlugin;
	protected final AbnormalTerminationNotificationInboundPort notificationInboundPort;

	protected MeteoStation(int wx, int wy) throws Exception {
		super(NB_THREADS, 0);
		this.testScenario = null;
		this.stationId = StationIdentifier.of("S-" + COUNTER.incrementAndGet());
		this.region = MeteoRegion.GENERIC;
		this.windChannel = "channel0";
		this.stationPosition = new Position(100.0, 100.0);
		this.notificationInboundPort = new AbnormalTerminationNotificationInboundPort(this);
		this.notificationInboundPort.publishPort();
		this.configureTracer(wx, wy);
	}

	protected MeteoStation(String reflectionInboundPortURI, TestScenario testScenario, String stationId, String region,
			String windChannel, int wx, int wy) throws Exception {
		this(reflectionInboundPortURI, testScenario, StationIdentifier.of(stationId), MeteoRegion.fromString(region),
				windChannel, defaultPositionFor(MeteoRegion.fromString(region)), wx, wy);
	}

	protected MeteoStation(String reflectionInboundPortURI, TestScenario testScenario, String stationId, String region,
			String windChannel, int positionX, int positionY, int wx, int wy) throws Exception {
		this(reflectionInboundPortURI, testScenario, StationIdentifier.of(stationId), MeteoRegion.fromString(region),
				windChannel, new Position(positionX, positionY), wx, wy);
	}

	protected MeteoStation(String reflectionInboundPortURI, TestScenario testScenario, StationIdentifier stationId,
			MeteoRegion region, String windChannel, PositionI stationPosition, int wx, int wy) throws Exception {
		super(reflectionInboundPortURI, NB_THREADS, NB_SCHEDULABLE_THREADS);
		if (testScenario == null || stationId == null || region == null || windChannel == null || stationPosition == null) {
			throw new IllegalArgumentException("station constructor arguments must be non null");
		}
		this.testScenario = testScenario;
		this.stationId = stationId;
		this.region = region;
		this.windChannel = windChannel;
		this.stationPosition = stationPosition;
		this.notificationInboundPort = new AbnormalTerminationNotificationInboundPort(this);
		this.notificationInboundPort.publishPort();
		this.configureTracer(wx, wy);
	}

	private static PositionI defaultPositionFor(MeteoRegion region) {
		switch (region) {
		case NORTH:
			return new Position(120.0, 820.0);
		case SOUTH:
			return new Position(780.0, 160.0);
		case COAST:
			return new Position(120.0, 180.0);
		case GENERIC:
		default:
			return new Position(500.0, 500.0);
		}
	}

	private void configureTracer(int wx, int wy) {
		this.getTracer().setTitle(this.getClass().getSimpleName() + " <" + stationId + "> "
				+ this.getReflectionInboundPortURI());
		this.getTracer().setRelativePosition(wx, wy);
		this.toggleTracing();
	}

	private WindObservationMessage makeWindMessage(WindObservationSample sample) {
		return new WindObservationMessage(this.stationId, this.region, this.stationPosition, sample, Instant.now());
	}

	private void installBasePluginsIfNeeded() throws Exception {
		if (this.regPlugin == null) {
			this.regPlugin = new RegistrationPlugin();
			this.regPlugin.setBrokerRegistrationInboundURI(DistributedBrokerPortURIs.localRegistrationPortURI());
			this.regPlugin.setPluginURI(REG_PLUGIN_URI + "-" + stationId.value());
			this.installPlugin(this.regPlugin);
		}
		if (this.receivingPlugin == null) {
			this.receivingPlugin = new ReceivingPlugin();
			this.receivingPlugin.setPluginURI(REC_PLUGIN_URI + "-" + stationId.value());
			this.installPlugin(this.receivingPlugin);
		}
		this.regPlugin.setReceptionPortURI(this.receivingPlugin.getReceptionPortURI());
		this.receivingPlugin.setRegistrationPlugin(this.regPlugin);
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

		this.doRegisterFree();
		this.doInstallPublishingPlugin();
		Thread.sleep(1500);
		this.doPublishBurst(
				WindObservationSample.of(14.0, 20.0, 18.0),
				WindObservationSample.of(18.0, 15.0, 24.0),
				WindObservationSample.of(22.0, 5.0, 32.0));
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
			this.pubPlugin = new PublishingPlugin();
			this.pubPlugin.setPluginURI(PUB_PLUGIN_URI + "-" + stationId.value());
			this.pubPlugin.setReceptionPortURI(this.receivingPlugin.getReceptionPortURI());
			this.pubPlugin.setRegistrationPlugin(this.regPlugin);
			this.pubPlugin.setAbnormalTerminationNotificationInboundPortURI(this.notificationInboundPort.getPortURI());
			this.installPlugin(this.pubPlugin);
			this.traceMessage("[" + stationId + "] PublishingPlugin installed (channel=" + windChannel + ")\n");
		} catch (Exception e) {
			this.traceMessage("[" + stationId + "] install PublishingPlugin failed: " + e + "\n");
		}
	}

	public void doPublishWind(double windSpeed, double directionDeg, double gust) {
		this.doPublishWind(WindObservationSample.of(windSpeed, directionDeg, gust));
	}

	public void doPublishWind(WindObservationSample sample) {
		try {
			MessageI msg = makeWindMessage(sample);
			this.traceMessage("[" + stationId + "] publish wind on " + windChannel + " " + sample + "\n");
			this.pubPlugin.publish(this.windChannel, msg);
		} catch (UnknownChannelException e) {
			this.traceMessage("[" + stationId + "] publish refused (UnknownChannel): " + windChannel + "\n");
		} catch (Exception e) {
			this.traceMessage("[" + stationId + "] publish failed: " + e + "\n");
		}
	}

	public void doPublishBurst(double[][] values) {
		if (values == null) {
			this.doPublishBurst(new WindObservationSample[0]);
			return;
		}
		ArrayList<WindObservationSample> samples = new ArrayList<WindObservationSample>();
		for (double[] v : values) {
			if (v != null && v.length >= 3) {
				samples.add(WindObservationSample.of(v[0], v[1], v[2]));
			}
		}
		this.doPublishBurst(samples.toArray(new WindObservationSample[samples.size()]));
	}

	public void doPublishBurst(WindObservationSample... samples) {
		try {
			ArrayList<MessageI> messages = new ArrayList<MessageI>();
			if (samples != null) {
				for (WindObservationSample sample : samples) {
					if (sample != null) {
						messages.add(makeWindMessage(sample));
					}
				}
			}
			this.traceMessage("[" + stationId + "] publish WIND BURST on " + windChannel
					+ " region=" + region + " size=" + messages.size() + "\n");
			this.pubPlugin.publish(this.windChannel, messages);
		} catch (UnknownChannelException e) {
			this.traceMessage("[" + stationId + "] burst refused (UnknownChannel): " + windChannel + "\n");
		} catch (Exception e) {
			this.traceMessage("[" + stationId + "] burst publish failed: " + e + "\n");
		}
	}

	public void doAsyncPublishBurstAndNotify(double[][] values) {
		if (values == null) {
			this.doAsyncPublishBurstAndNotify(new WindObservationSample[0]);
			return;
		}
		ArrayList<WindObservationSample> samples = new ArrayList<WindObservationSample>();
		for (double[] v : values) {
			if (v != null && v.length >= 3) {
				samples.add(WindObservationSample.of(v[0], v[1], v[2]));
			}
		}
		this.doAsyncPublishBurstAndNotify(samples.toArray(new WindObservationSample[samples.size()]));
	}

	public void doAsyncPublishBurstAndNotify(WindObservationSample... samples) {
		try {
			ArrayList<MessageI> messages = new ArrayList<MessageI>();
			if (samples != null) {
				for (WindObservationSample sample : samples) {
					if (sample != null) {
						messages.add(makeWindMessage(sample));
					}
				}
			}
			this.traceMessage("[" + stationId + "] async publish+notify WIND BURST on "
					+ windChannel + " size=" + messages.size() + "\n");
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

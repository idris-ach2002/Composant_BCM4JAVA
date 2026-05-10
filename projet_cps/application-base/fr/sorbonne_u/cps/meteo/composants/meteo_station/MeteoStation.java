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

/**
 * The class <code>MeteoStation</code> implements one component of the CPS publish/subscribe application.
 *
 * <p><strong>Description</strong></p>
 *
 *
 * <p><strong>Implementation Invariants</strong></p>
 *
 * <pre>
 * invariant	{@code true}	// no implementation invariant.
 * </pre>
 *
 * <p><strong>Invariants</strong></p>
 *
 * <pre>
 * invariant	{@code true}	// no invariant.
 * </pre>
 */
@OfferedInterfaces(offered = { AbnormalTerminationNotificationCI.class })
public class MeteoStation extends AbstractComponent implements AbnormalTerminationNotificationImplI {
	/**
	 * Number of component service threads reserved for this component.
	 */
	public static final int NB_THREADS = 2;
	/**
	 * Number of schedulable component threads reserved for timed tasks.
	 */
	public static final int NB_SCHEDULABLE_THREADS = 2;

	/**
	 * Shared counter used to build deterministic default identifiers.
	 */
	private static final AtomicInteger COUNTER = new AtomicInteger(0);

	/**
	 * URI used to install the component registration plug-in.
	 */
	protected static final String REG_PLUGIN_URI = "meteo-station-registration-plugin";
	/**
	 * URI used to install the component receiving plug-in.
	 */
	protected static final String REC_PLUGIN_URI = "meteo-station-receiving-plugin";
	/**
	 * URI used to install the component publishing plug-in.
	 */
	protected static final String PUB_PLUGIN_URI = "meteo-station-publication-plugin";

	/**
	 * Map position at which the station produces wind observations.
	 */
	protected final PositionI stationPosition;
	/**
	 * Timed scenario driving the deterministic actions of this component.
	 */
	protected final TestScenario testScenario;
	/**
	 * Business identifier of the meteo station publishing observations.
	 */
	protected final StationIdentifier stationId;
	/**
	 * Meteo region in which this component produces or consumes messages.
	 */
	protected final MeteoRegion region;
	/**
	 * Channel used to publish or receive wind observations for the region.
	 */
	protected final String windChannel;

	/**
	 * Registration plug-in used to declare the client and its subscriptions to the broker.
	 */
	protected RegistrationPlugin regPlugin;
	/**
	 * Receiving plug-in exposing the client reception port and dispatching delivered messages.
	 */
	protected ReceivingPlugin receivingPlugin;
	/**
	 * Publishing plug-in used to send application messages through broker channels.
	 */
	protected PublishingPlugin pubPlugin;
	/**
	 * Inbound port receiving abnormal task termination notifications.
	 */
	protected final AbnormalTerminationNotificationInboundPort notificationInboundPort;

	/**
	 * Create an instance of <code>MeteoStation</code>.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code this.testScenario == null}
	 * post	{@code this.testScenario == null}
	 * post	{@code this.region == MeteoRegion.GENERIC}
	 * post	{@code this.stationPosition != null}
	 * post	{@code this.notificationInboundPort != null}
	 * </pre>
	 *
	 * @param wx	the wx used by this operation.
	 * @param wy	the wy used by this operation.
	 * @throws Exception	if the operation cannot be completed.
	 */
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

	/**
	 * Create an instance of <code>MeteoStation</code>.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code reflectionInboundPortURI != null && !reflectionInboundPortURI.isEmpty()}
	 * pre	{@code stationId != null && !stationId.isEmpty()}
	 * pre	{@code region != null}
	 * pre	{@code windChannel != null && !windChannel.isEmpty()}
	 * post	{@code getClass() == MeteoStation.class}
	 * </pre>
	 *
	 * @param reflectionInboundPortURI	the reflection inbound port uri used by this operation.
	 * @param testScenario	the test scenario used by this operation.
	 * @param stationId	the station id used by this operation.
	 * @param region	the region used by this operation.
	 * @param windChannel	the wind channel used by this operation.
	 * @param wx	the wx used by this operation.
	 * @param wy	the wy used by this operation.
	 * @throws Exception	if the operation cannot be completed.
	 */
	protected MeteoStation(String reflectionInboundPortURI, TestScenario testScenario, String stationId, String region,
			String windChannel, int wx, int wy) throws Exception {
		this(reflectionInboundPortURI, testScenario, StationIdentifier.of(stationId), MeteoRegion.fromString(region),
				windChannel, defaultPositionFor(MeteoRegion.fromString(region)), wx, wy);
	}

	/**
	 * Create an instance of <code>MeteoStation</code>.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code reflectionInboundPortURI != null && !reflectionInboundPortURI.isEmpty()}
	 * pre	{@code stationId != null && !stationId.isEmpty()}
	 * pre	{@code region != null}
	 * pre	{@code windChannel != null && !windChannel.isEmpty()}
	 * post	{@code getClass() == MeteoStation.class}
	 * </pre>
	 *
	 * @param reflectionInboundPortURI	the reflection inbound port uri used by this operation.
	 * @param testScenario	the test scenario used by this operation.
	 * @param stationId	the station id used by this operation.
	 * @param region	the region used by this operation.
	 * @param windChannel	the wind channel used by this operation.
	 * @param positionX	the position x used by this operation.
	 * @param positionY	the position y used by this operation.
	 * @param wx	the wx used by this operation.
	 * @param wy	the wy used by this operation.
	 * @throws Exception	if the operation cannot be completed.
	 */
	protected MeteoStation(String reflectionInboundPortURI, TestScenario testScenario, String stationId, String region,
			String windChannel, int positionX, int positionY, int wx, int wy) throws Exception {
		this(reflectionInboundPortURI, testScenario, StationIdentifier.of(stationId), MeteoRegion.fromString(region),
				windChannel, new Position(positionX, positionY), wx, wy);
	}

	/**
	 * Create an instance of <code>MeteoStation</code>.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code reflectionInboundPortURI != null && !reflectionInboundPortURI.isEmpty()}
	 * pre	{@code stationId != null}
	 * pre	{@code region != null}
	 * pre	{@code windChannel != null && !windChannel.isEmpty()}
	 * pre	{@code stationPosition != null}
	 * post	{@code this.testScenario == testScenario}
	 * post	{@code this.stationId == stationId}
	 * post	{@code this.region == region}
	 * post	{@code this.windChannel == windChannel}
	 * post	{@code this.stationPosition == stationPosition}
	 * post	{@code this.notificationInboundPort != null}
	 * </pre>
	 *
	 * @param reflectionInboundPortURI	the reflection inbound port uri used by this operation.
	 * @param testScenario	the test scenario used by this operation.
	 * @param stationId	the station id used by this operation.
	 * @param region	the region used by this operation.
	 * @param windChannel	the wind channel used by this operation.
	 * @param stationPosition	the station position used by this operation.
	 * @param wx	the wx used by this operation.
	 * @param wy	the wy used by this operation.
	 * @throws Exception	if the operation cannot be completed.
	 */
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

	/**
	 * Return the default position for value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code region != null}
	 * post	{@code return != null}
	 * </pre>
	 *
	 * @param region	the region used by this operation.
	 * @return	the result produced by this operation.
	 */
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

	/**
	 * Execute the <code>configureTracer</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	the component tracer title and position are configured.
	 * </pre>
	 *
	 * @param wx	the wx used by this operation.
	 * @param wy	the wy used by this operation.
	 */
	private void configureTracer(int wx, int wy) {
		this.getTracer().setTitle(this.getClass().getSimpleName() + " <" + stationId + "> "
				+ this.getReflectionInboundPortURI());
		this.getTracer().setRelativePosition(wx, wy);
		this.toggleTracing();
	}

	/**
	 * Return the make wind message value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code sample != null}
	 * post	{@code return == new WindObservationMessage(this.stationId, this.region, this.stationPosition, sample, Instant.now())}
	 * </pre>
	 *
	 * @param sample	the sample used by this operation.
	 * @return	the result produced by this operation.
	 */
	private WindObservationMessage makeWindMessage(WindObservationSample sample) {
		return new WindObservationMessage(this.stationId, this.region, this.stationPosition, sample, Instant.now());
	}

	/**
	 * Execute the <code>installBasePluginsIfNeeded</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	the required plug-ins and ports are installed on the component.
	 * </pre>
	 *
	 * @throws Exception	if the operation cannot be completed.
	 */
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

	/**
	 * Implementation of the inherited <code>execute</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	the component execution phase has been started.
	 * </pre>
	 *
	 * @throws Exception	if the operation cannot be completed.
	 */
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

	/**
	 * Execute the <code>doRegisterFree</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	the component is registered in the publication/subscription system.
	 * </pre>
	 *
	 */
	public void doRegisterFree() {
		try {
			this.regPlugin.register(RegistrationClass.FREE);
			this.traceMessage("[" + stationId + "] registered FREE, brokerPubURI="
					+ this.regPlugin.getBrokerPublishingInboundURI() + "\n");
		} catch (Exception e) {
			this.traceMessage("[" + stationId + "] register FREE failed: " + e + "\n");
		}
	}

	/**
	 * Execute the <code>doInstallPublishingPlugin</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	the required plug-ins and ports are installed on the component.
	 * </pre>
	 *
	 */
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

	/**
	 * Execute the <code>doPublishWind</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code !Double.isNaN(windSpeed) && windSpeed >= 0.0}
	 * pre	{@code !Double.isNaN(directionDeg)}
	 * pre	{@code !Double.isNaN(gust) && gust >= 0.0}
	 * post	the publication has been submitted to the broker.
	 * </pre>
	 *
	 * @param windSpeed	the wind speed used by this operation.
	 * @param directionDeg	the direction deg used by this operation.
	 * @param gust	the gust used by this operation.
	 */
	public void doPublishWind(double windSpeed, double directionDeg, double gust) {
		this.doPublishWind(WindObservationSample.of(windSpeed, directionDeg, gust));
	}

	/**
	 * Execute the <code>doPublishWind</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code sample != null}
	 * post	the publication has been submitted to the broker.
	 * </pre>
	 *
	 * @param sample	the sample used by this operation.
	 */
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

	/**
	 * Execute the <code>doPublishBurst</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code values != null}
	 * post	the publication has been submitted to the broker.
	 * </pre>
	 *
	 * @param values	the values used by this operation.
	 */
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

	/**
	 * Execute the <code>doPublishBurst</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code samples != null}
	 * post	the publication has been submitted to the broker.
	 * </pre>
	 *
	 * @param samples	the samples used by this operation.
	 */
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

	/**
	 * Execute the <code>doAsyncPublishBurstAndNotify</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code values != null}
	 * post	the asynchronous publication has been submitted to the broker.
	 * </pre>
	 *
	 * @param values	the values used by this operation.
	 */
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

	/**
	 * Execute the <code>doAsyncPublishBurstAndNotify</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code samples != null}
	 * post	the asynchronous publication has been submitted to the broker.
	 * </pre>
	 *
	 * @param samples	the samples used by this operation.
	 */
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

	/**
	 * Implementation of the inherited <code>notifyAbnormalTermination</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code offeredInterface != null}
	 * pre	{@code inboundPortURI != null && !inboundPortURI.isEmpty()}
	 * pre	{@code serviceName != null && !serviceName.isEmpty()}
	 * pre	{@code actualParameters != null}
	 * post	the abnormal termination notification has been taken into account.
	 * </pre>
	 *
	 * @param offeredInterface	the offered interface used by this operation.
	 * @param inboundPortURI	the inbound port uri used by this operation.
	 * @param serviceName	the service name used by this operation.
	 * @param actualParameters	the actual parameters used by this operation.
	 * @param t	the t used by this operation.
	 * @throws Exception	if the operation cannot be completed.
	 */
	@Override
	public void notifyAbnormalTermination(
			Class<? extends OfferedCI> offeredInterface,
			String inboundPortURI,
			String serviceName,
			Serializable[] actualParameters,
			Throwable t) throws Exception {
		this.traceMessage("[" + stationId + "] abnormal termination notified by " + serviceName + ": " + t + "\n");
	}

	/**
	 * Implementation of the inherited <code>finalise</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// component ports are disconnected.
	 * </pre>
	 *
	 * @throws Exception	if the operation cannot be completed.
	 */
	@Override
	public synchronized void finalise() throws Exception {
		super.finalise();
	}

	/**
	 * Implementation of the inherited <code>shutdown</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// component resources are released.
	 * </pre>
	 *
	 * @throws ComponentShutdownException	if the operation cannot be completed.
	 */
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

	/**
	 * Execute the <code>asyncReceiveFromBroker</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code channel != null && !channel.isEmpty()}
	 * pre	{@code message != null}
	 * post	the received message is submitted to the local receiver logic.
	 * </pre>
	 *
	 * @param channel	the channel used by this operation.
	 * @param message	the message used by this operation.
	 */
	public void asyncReceiveFromBroker(String channel, MessageI message) {
		this.traceMessage("[ASYNC-IN] owner=" + this.getClass().getSimpleName()
				+ " channel=" + channel + " one message\n");
		if (this.receivingPlugin == null) {
			this.traceMessage("[ASYNC-IN] receivingPlugin == null, message dropped on channel " + channel + "\n");
			return;
		}
		this.receivingPlugin.receive(channel, message);
	}

	/**
	 * Execute the <code>asyncReceiveFromBroker</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code channel != null && !channel.isEmpty()}
	 * pre	{@code messages != null}
	 * pre	{@code java.util.stream.Stream.of(messages).allMatch(e -> e != null)}
	 * post	the received message is submitted to the local receiver logic.
	 * </pre>
	 *
	 * @param channel	the channel used by this operation.
	 * @param messages	the messages used by this operation.
	 */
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

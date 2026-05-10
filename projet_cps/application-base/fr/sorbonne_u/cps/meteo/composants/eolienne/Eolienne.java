package fr.sorbonne_u.cps.meteo.composants.eolienne;

import java.time.Duration;
import java.util.ArrayList;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

import fr.sorbonne_u.components.AbstractComponent;
import fr.sorbonne_u.components.exceptions.ComponentShutdownException;
import fr.sorbonne_u.components.utils.tests.TestScenario;
import fr.sorbonne_u.cps.meteo.interfaces.MeteoAlertI;
import fr.sorbonne_u.cps.meteo.interfaces.PositionI;
import fr.sorbonne_u.cps.meteo.interfaces.RegionI;
import fr.sorbonne_u.cps.meteo.interfaces.WindDataI;
import fr.sorbonne_u.cps.meteo.system.EolienneFilterProfile;
import fr.sorbonne_u.cps.meteo.system.MeteoFilters;
import fr.sorbonne_u.cps.meteo.system.MeteoRegion;
import fr.sorbonne_u.cps.meteo.system.Position;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageFilterI;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageI;
import fr.sorbonne_u.cps.pubsub.interfaces.RegistrationCI.RegistrationClass;
import fr.sorbonne_u.cps.pubsub.plugins.RegistrationPlugin;
import fr.sorbonne_u.cps.pubsub.plugins.client.ReceivingPlugin;
import fr.sorbonne_u.cps.pubsub.system.distributed.DistributedBrokerPortURIs;
import fr.sorbonne_u.utils.aclocks.ClocksServer;

/**
 * Wind turbine component used in the meteo application scenario.
 *
 * It subscribes with typed application filters, consumes WindDataI and
 * MeteoAlertI payloads, computes a distance-weighted resulting wind and enters
 * or leaves protection mode according to alerts that geometrically concern its
 * position.
 */
public class Eolienne extends AbstractComponent {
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
	protected static final String REG_PLUGIN_URI = "eolienne-registration-plugin";
	/**
	 * URI used to install the component receiving plug-in.
	 */
	protected static final String REC_PLUGIN_URI = "eolienne-receiving-plugin";

	/**
	 * Timed scenario driving the deterministic actions of this component.
	 */
	protected final TestScenario testScenario;
	/**
	 * Business identifier of the wind turbine in the meteo scenario.
	 */
	protected final String eolId;
	/**
	 * Meteo region in which this component produces or consumes messages.
	 */
	protected final MeteoRegion region;
	/**
	 * Channel used to publish or receive wind observations for the region.
	 */
	protected final String windChannel;
	/**
	 * Channel used to publish or receive weather alerts.
	 */
	protected final String alertChannel;
	/**
	 * Map position used to decide whether an alert affects the wind turbine.
	 */
	protected final PositionI eoliennePosition;
	/**
	 * Subscription profile defining which meteo messages this turbine accepts.
	 */
	protected final EolienneFilterProfile filterProfile;

	/**
	 * Registration plug-in used to declare the client and its subscriptions to the broker.
	 */
	protected RegistrationPlugin regPlugin;
	/**
	 * Receiving plug-in exposing the client reception port and dispatching delivered messages.
	 */
	protected ReceivingPlugin receivingPlugin;

	/**
	 * Batch of wind data samples waiting to be aggregated.
	 */
	protected final ArrayList<WindDataI> buffer = new ArrayList<WindDataI>();
	/**
	 * Monitor protecting wind aggregation state and protection mode.
	 */
	protected final Object stateLock = new Object();
	/**
	 * Monitor protecting pending asynchronous wind receive requests.
	 */
	protected final Object futuresLock = new Object();

	/**
	 * Current horizontal component of the aggregated wind vector.
	 */
	protected double avgX = 0.0;
	/**
	 * Current vertical component of the aggregated wind vector.
	 */
	protected double avgY = 0.0;
	/**
	 * Current averaged wind force computed from received samples.
	 */
	protected double avgForce = 0.0;
	/**
	 * Current wind orientation computed from the aggregated vector.
	 */
	protected double orientationDeg = 0.0;
	/**
	 * Protection-mode flag activated when a relevant meteo alert is received.
	 */
	protected volatile boolean shutdownMode = false;

	/**
	 * Pending asynchronous wind receptions armed for the turbine scenario.
	 */
	protected final ArrayList<Future<MessageI>> armedWindFutures = new ArrayList<Future<MessageI>>();

	/**
	 * Create an instance of <code>Eolienne</code>.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code this.testScenario == null}
	 * post	{@code this.testScenario == null}
	 * post	{@code this.region == MeteoRegion.GENERIC}
	 * post	{@code this.filterProfile == EolienneFilterProfile.NORTH_OPERATIONAL}
	 * post	{@code this.eoliennePosition != null}
	 * </pre>
	 *
	 * @throws Exception	if the operation cannot be completed.
	 */
	protected Eolienne() throws Exception {
		super(NB_THREADS, 0);
		this.testScenario = null;
		this.eolId = "E-" + COUNTER.incrementAndGet();
		this.region = MeteoRegion.GENERIC;
		this.windChannel = "channel0";
		this.alertChannel = "channel1";
		this.filterProfile = EolienneFilterProfile.NORTH_OPERATIONAL;
		this.eoliennePosition = new Position(500.0, 500.0);
		this.configureTracer(3, 0);
	}

	/**
	 * Create an instance of <code>Eolienne</code>.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code reflectionInboundPortURI != null && !reflectionInboundPortURI.isEmpty()}
	 * pre	{@code eolId != null && !eolId.isEmpty()}
	 * pre	{@code region != null}
	 * pre	{@code windChannel != null && !windChannel.isEmpty()}
	 * pre	{@code alertChannel != null && !alertChannel.isEmpty()}
	 * post	{@code getClass() == Eolienne.class}
	 * </pre>
	 *
	 * @param reflectionInboundPortURI	the reflection inbound port uri used by this operation.
	 * @param testScenario	the test scenario used by this operation.
	 * @param eolId	the eol id used by this operation.
	 * @param region	the region used by this operation.
	 * @param windChannel	the wind channel used by this operation.
	 * @param alertChannel	the alert channel used by this operation.
	 * @param filterProfile	the filter profile used by this operation.
	 * @param wx	the wx used by this operation.
	 * @param wy	the wy used by this operation.
	 * @throws Exception	if the operation cannot be completed.
	 */
	protected Eolienne(String reflectionInboundPortURI, TestScenario testScenario, String eolId, String region,
			String windChannel, String alertChannel, int filterProfile, int wx, int wy) throws Exception {
		this(reflectionInboundPortURI, testScenario, eolId, MeteoRegion.fromString(region), windChannel, alertChannel,
				EolienneFilterProfile.fromLegacyIndex(filterProfile), defaultPositionFor(MeteoRegion.fromString(region)), wx, wy);
	}

	/**
	 * Create an instance of <code>Eolienne</code>.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code reflectionInboundPortURI != null && !reflectionInboundPortURI.isEmpty()}
	 * pre	{@code eolId != null && !eolId.isEmpty()}
	 * pre	{@code region != null}
	 * pre	{@code windChannel != null && !windChannel.isEmpty()}
	 * pre	{@code alertChannel != null && !alertChannel.isEmpty()}
	 * post	{@code getClass() == Eolienne.class}
	 * </pre>
	 *
	 * @param reflectionInboundPortURI	the reflection inbound port uri used by this operation.
	 * @param testScenario	the test scenario used by this operation.
	 * @param eolId	the eol id used by this operation.
	 * @param region	the region used by this operation.
	 * @param windChannel	the wind channel used by this operation.
	 * @param alertChannel	the alert channel used by this operation.
	 * @param filterProfile	the filter profile used by this operation.
	 * @param positionX	the position x used by this operation.
	 * @param positionY	the position y used by this operation.
	 * @param wx	the wx used by this operation.
	 * @param wy	the wy used by this operation.
	 * @throws Exception	if the operation cannot be completed.
	 */
	protected Eolienne(String reflectionInboundPortURI, TestScenario testScenario, String eolId, String region,
			String windChannel, String alertChannel, int filterProfile, int positionX, int positionY, int wx, int wy)
			throws Exception {
		this(reflectionInboundPortURI, testScenario, eolId, MeteoRegion.fromString(region), windChannel, alertChannel,
				EolienneFilterProfile.fromLegacyIndex(filterProfile), new Position(positionX, positionY), wx, wy);
	}

	/**
	 * Create an instance of <code>Eolienne</code>.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code reflectionInboundPortURI != null && !reflectionInboundPortURI.isEmpty()}
	 * pre	{@code eolId != null && !eolId.isEmpty()}
	 * pre	{@code region != null}
	 * pre	{@code windChannel != null && !windChannel.isEmpty()}
	 * pre	{@code alertChannel != null && !alertChannel.isEmpty()}
	 * pre	{@code filterProfile != null}
	 * post	{@code getClass() == Eolienne.class}
	 * </pre>
	 *
	 * @param reflectionInboundPortURI	the reflection inbound port uri used by this operation.
	 * @param testScenario	the test scenario used by this operation.
	 * @param eolId	the eol id used by this operation.
	 * @param region	the region used by this operation.
	 * @param windChannel	the wind channel used by this operation.
	 * @param alertChannel	the alert channel used by this operation.
	 * @param filterProfile	the filter profile used by this operation.
	 * @param positionX	the position x used by this operation.
	 * @param positionY	the position y used by this operation.
	 * @param wx	the wx used by this operation.
	 * @param wy	the wy used by this operation.
	 * @throws Exception	if the operation cannot be completed.
	 */
	protected Eolienne(String reflectionInboundPortURI, TestScenario testScenario, String eolId, MeteoRegion region,
			String windChannel, String alertChannel, EolienneFilterProfile filterProfile, int positionX, int positionY,
			int wx, int wy) throws Exception {
		this(reflectionInboundPortURI, testScenario, eolId, region, windChannel, alertChannel, filterProfile,
				new Position(positionX, positionY), wx, wy);
	}

	/**
	 * Create an instance of <code>Eolienne</code>.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code reflectionInboundPortURI != null && !reflectionInboundPortURI.isEmpty()}
	 * pre	{@code eolId != null && !eolId.isEmpty()}
	 * pre	{@code region != null}
	 * pre	{@code windChannel != null && !windChannel.isEmpty()}
	 * pre	{@code alertChannel != null && !alertChannel.isEmpty()}
	 * pre	{@code filterProfile != null}
	 * pre	{@code eoliennePosition != null}
	 * post	{@code this.testScenario == testScenario}
	 * post	{@code this.eolId == eolId}
	 * post	{@code this.region == region}
	 * post	{@code this.windChannel == windChannel}
	 * post	{@code this.alertChannel == alertChannel}
	 * post	{@code this.filterProfile == filterProfile}
	 * </pre>
	 *
	 * @param reflectionInboundPortURI	the reflection inbound port uri used by this operation.
	 * @param testScenario	the test scenario used by this operation.
	 * @param eolId	the eol id used by this operation.
	 * @param region	the region used by this operation.
	 * @param windChannel	the wind channel used by this operation.
	 * @param alertChannel	the alert channel used by this operation.
	 * @param filterProfile	the filter profile used by this operation.
	 * @param eoliennePosition	the eolienne position used by this operation.
	 * @param wx	the wx used by this operation.
	 * @param wy	the wy used by this operation.
	 * @throws Exception	if the operation cannot be completed.
	 */
	protected Eolienne(String reflectionInboundPortURI, TestScenario testScenario, String eolId, MeteoRegion region,
			String windChannel, String alertChannel, EolienneFilterProfile filterProfile, PositionI eoliennePosition,
			int wx, int wy) throws Exception {
		super(reflectionInboundPortURI, NB_THREADS, NB_SCHEDULABLE_THREADS);
		if (testScenario == null || eolId == null || region == null || windChannel == null || alertChannel == null
				|| filterProfile == null || eoliennePosition == null) {
			throw new IllegalArgumentException("eolienne constructor arguments must be non null");
		}
		this.testScenario = testScenario;
		this.eolId = eolId;
		this.region = region;
		this.windChannel = windChannel;
		this.alertChannel = alertChannel;
		this.filterProfile = filterProfile;
		this.eoliennePosition = eoliennePosition;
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
			return new Position(160.0, 780.0);
		case SOUTH:
			return new Position(740.0, 160.0);
		case COAST:
			return new Position(200.0, 180.0);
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
		this.getTracer().setTitle(this.getClass().getSimpleName() + " <" + eolId + "> "
				+ this.getReflectionInboundPortURI());
		this.getTracer().setRelativePosition(wx, wy);
		this.toggleTracing();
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
			this.regPlugin.setPluginURI(REG_PLUGIN_URI + "-" + eolId);
			this.installPlugin(this.regPlugin);
		}
		if (this.receivingPlugin == null) {
			this.receivingPlugin = new ReceivingPlugin();
			this.receivingPlugin.setPluginURI(REC_PLUGIN_URI + "-" + eolId);
			this.installPlugin(this.receivingPlugin);
		}

		this.regPlugin.setReceptionPortURI(this.receivingPlugin.getReceptionPortURI());
		this.receivingPlugin.setRegistrationPlugin(this.regPlugin);
		this.receivingPlugin.setMessageHandler((channel, msg) -> processMessage(channel, msg));
	}

	/**
	 * Execute the <code>processMessage</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code channel != null && !channel.isEmpty()}
	 * pre	{@code msg != null}
	 * post	the received meteorological data has been integrated in the local state.
	 * </pre>
	 *
	 * @param channel	the channel used by this operation.
	 * @param msg	the msg used by this operation.
	 */
	protected void processMessage(String channel, MessageI msg) {
		Object payload = (msg == null ? null : msg.getPayload());
		if (payload instanceof WindDataI) {
			WindDataI wd = (WindDataI) payload;
			this.traceMessage("[" + eolId + "] RECV wind on " + channel + " force=" + wd.force() + "\n");
			this.acceptWindData(wd);
			this.computeResultingWind();
		} else if (payload instanceof MeteoAlertI) {
			this.handleAlert(channel, (MeteoAlertI) payload);
		} else {
			this.traceMessage("[" + eolId + "] received payload=" + String.valueOf(payload) + "\n");
		}
	}

	/**
	 * Execute the <code>handleAlert</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code channel != null && !channel.isEmpty()}
	 * pre	{@code alert != null}
	 * post	the received meteorological data has been integrated in the local state.
	 * </pre>
	 *
	 * @param channel	the channel used by this operation.
	 * @param alert	the alert used by this operation.
	 */
	protected void handleAlert(String channel, MeteoAlertI alert) {
		boolean concernsMe = this.alertConcernsThisEolienne(alert);
		this.traceMessage("[" + eolId + "] ALERT received on " + channel
				+ ": level=" + alert.getLevel()
				+ " type=" + alert.getAlertType()
				+ " concernsMe=" + concernsMe + "\n");
		if (!concernsMe) {
			return;
		}

		if (alert.getLevel() == MeteoAlertI.Level.RED || alert.getLevel() == MeteoAlertI.Level.SCARLET) {
			synchronized (stateLock) {
				shutdownMode = true;
				buffer.clear();
			}
			this.traceMessage("[" + eolId + "] >>> PROTECTION MODE ON (shutdown)\n");
		} else if (alert.getLevel() == MeteoAlertI.Level.GREEN || alert.getLevel() == MeteoAlertI.Level.YELLOW) {
			synchronized (stateLock) {
				shutdownMode = false;
			}
			this.traceMessage("[" + eolId + "] >>> PROTECTION MODE OFF (normal operation)\n");
		}
	}

	/**
	 * Return the alert concerns this eolienne value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code alert != null}
	 * post	{@code return} iff the alert region intersects the turbine region.
	 * </pre>
	 *
	 * @param alert	the alert used by this operation.
	 * @return	the result produced by this operation.
	 */
	private boolean alertConcernsThisEolienne(MeteoAlertI alert) {
		RegionI[] regions = alert.getRegions();
		if (regions == null) {
			return false;
		}
		for (int i = 0; i < regions.length; i++) {
			if (regions[i] != null && regions[i].in(this.eoliennePosition)) {
				return true;
			}
		}
		return false;
	}

	/**
	 * Execute the <code>acceptWindData</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code data != null}
	 * post	the received meteorological data has been integrated in the local state.
	 * </pre>
	 *
	 * @param data	the data used by this operation.
	 */
	public void acceptWindData(WindDataI data) {
		if (data == null) {
			return;
		}
		synchronized (this.stateLock) {
			if (this.shutdownMode) {
				this.traceMessage("[" + eolId + "] IGNORE wind (shutdown mode)\n");
				return;
			}
			this.buffer.add(data);
		}
		this.traceMessage("[" + eolId + "] wind accepted x=" + data.xComponent() + " y=" + data.yComponent()
				+ " force=" + data.force() + " from=" + data.getPosition() + "\n");
	}

	/**
	 * Execute the <code>computeResultingWind</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code this.orientationDeg == angle}
	 * </pre>
	 *
	 */
	public void computeResultingWind() {
		synchronized (this.stateLock) {
			if (this.shutdownMode || this.buffer.isEmpty()) {
				return;
			}

			double sumX = 0.0;
			double sumY = 0.0;
			double totalWeight = 0.0;
			for (WindDataI d : this.buffer) {
				double distance = ((Position) this.eoliennePosition).distanceTo(d.getPosition());
				double weight = 1.0 / Math.max(1.0, distance);
				sumX += d.xComponent() * weight;
				sumY += d.yComponent() * weight;
				totalWeight += weight;
			}

			this.avgX = sumX / totalWeight;
			this.avgY = sumY / totalWeight;
			this.avgForce = Math.sqrt(this.avgX * this.avgX + this.avgY * this.avgY);

			// The turbine faces the wind, hence it orients against the resulting vector.
			double angle = Math.toDegrees(Math.atan2(-this.avgY, -this.avgX));
			if (angle < 0.0) {
				angle += 360.0;
			}
			this.orientationDeg = angle;
			this.buffer.clear();
		}

		this.traceMessage("[" + eolId + "] resulting weighted wind avgForce=" + avgForce
				+ " orientationAgainstWindDeg=" + orientationDeg + "\n");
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

		this.regPlugin.register(RegistrationClass.FREE);
		this.receivingPlugin.subscribe(this.alertChannel, buildAlertFilter());
		this.receivingPlugin.subscribe(this.windChannel, buildWindFilter());
		Thread.sleep(6000);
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
			this.traceMessage("[" + eolId + "] registered FREE. position=" + eoliennePosition + "\n");
		} catch (Exception e) {
			this.traceMessage("[" + eolId + "] register FREE failed: " + e + "\n");
		}
	}

	/**
	 * Execute the <code>doSubscribe</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	the component subscription is installed in the broker.
	 * </pre>
	 *
	 */
	public void doSubscribe() {
		try {
			this.receivingPlugin.subscribe(this.windChannel, buildWindFilter());
			this.traceMessage("[" + eolId + "] subscribed wind=" + windChannel + " profile=" + filterProfile + "\n");

			this.receivingPlugin.subscribe(this.alertChannel, buildAlertFilter());
			this.traceMessage("[" + eolId + "] subscribed alerts=" + alertChannel + " region=" + region + "\n");
		} catch (Exception e) {
			this.traceMessage("[" + eolId + "] subscribe failed: " + e + "\n");
		}
	}

	/**
	 * Execute the <code>doArmWindFuture</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	the local waiting structure is prepared.
	 * </pre>
	 *
	 */
	public void doArmWindFuture() {
		try {
			Future<MessageI> f = this.receivingPlugin.getNextMessage(this.windChannel);
			synchronized (this.futuresLock) {
				this.armedWindFutures.add(f);
				this.traceMessage("[" + eolId + "] armed future " + this.armedWindFutures.size()
						+ " on " + this.windChannel + "\n");
			}
		} catch (Exception e) {
			this.traceMessage("[" + eolId + "] arm future failed: " + e + "\n");
		}
	}

	/**
	 * Execute the <code>doCheckWindFuture</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	the local waiting structure has been inspected.
	 * </pre>
	 *
	 */
	public void doCheckWindFuture() {
		try {
			synchronized (this.futuresLock) {
				if (this.armedWindFutures.isEmpty()) {
					this.traceMessage("[" + eolId + "] no armed future on wind\n");
					return;
				}
				for (int i = 0; i < this.armedWindFutures.size(); i++) {
					Future<MessageI> f = this.armedWindFutures.get(i);
					if (!f.isDone()) {
						this.traceMessage("[" + eolId + "] wind future #" + (i + 1) + " not completed yet\n");
						continue;
					}
					MessageI m = f.get();
					Object p = m == null ? null : m.getPayload();
					this.traceMessage("[" + eolId + "] wind future #" + (i + 1)
							+ " completed payload=" + String.valueOf(p) + "\n");
					this.processMessage(this.windChannel, m);
				}
			}
		} catch (Exception e) {
			this.traceMessage("[" + eolId + "] check future failed: " + e + "\n");
		}
	}

	/**
	 * Execute the <code>doWaitForAlertTimeout</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	the waiting delay has elapsed or the awaited message has been received.
	 * </pre>
	 *
	 * @param millis	the millis used by this operation.
	 */
	public void doWaitForAlertTimeout(long millis) {
		try {
			MessageI m = this.receivingPlugin.waitForNextMessage(this.alertChannel, Duration.ofMillis(millis));
			if (m == null) {
				this.traceMessage("[" + eolId + "] timed wait on alerts => timeout\n");
			} else {
				this.traceMessage("[" + eolId + "] timed wait on alerts => received " + m.getPayload() + "\n");
				this.processMessage(this.alertChannel, m);
			}
		} catch (Exception e) {
			this.traceMessage("[" + eolId + "] timed wait failed: " + e + "\n");
		}
	}

	/**
	 * Execute the <code>doSwitchToExtremeWindFilter</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	the active subscription filter has been updated.
	 * </pre>
	 *
	 */
	public void doSwitchToExtremeWindFilter() {
		try {
			this.receivingPlugin.modifyFilter(this.windChannel, MeteoFilters.extremeWind(this.region, 20.0, 35.0));
			this.traceMessage("[" + eolId + "] modified filter on " + windChannel + " => EXTREME\n");
		} catch (Exception e) {
			this.traceMessage("[" + eolId + "] modify filter failed: " + e + "\n");
		}
	}

	/**
	 * Execute the <code>doUnsubscribeWind</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	the component subscription is removed from the broker.
	 * </pre>
	 *
	 */
	public void doUnsubscribeWind() {
		try {
			this.receivingPlugin.unsubscribe(this.windChannel);
			this.traceMessage("[" + eolId + "] unsubscribed from " + windChannel + "\n");
		} catch (Exception e) {
			this.traceMessage("[" + eolId + "] unsubscribe wind failed: " + e + "\n");
		}
	}

	/**
	 * Execute the <code>doResubscribeWind</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	the component subscription is installed in the broker.
	 * </pre>
	 *
	 */
	public void doResubscribeWind() {
		try {
			this.receivingPlugin.subscribe(this.windChannel, buildWindFilter());
			this.traceMessage("[" + eolId + "] resubscribed to " + windChannel + " with base profile\n");
		} catch (Exception e) {
			this.traceMessage("[" + eolId + "] resubscribe wind failed: " + e + "\n");
		}
	}

	/**
	 * Return the build alert filter value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code return == MeteoFilters.alertsForRegion(this.region)}
	 * </pre>
	 *
	 * @return	the result produced by this operation.
	 */
	protected MessageFilterI buildAlertFilter() {
		return MeteoFilters.alertsForRegion(this.region);
	}

	/**
	 * Return the build wind filter value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code return != null}
	 * </pre>
	 *
	 * @return	the result produced by this operation.
	 */
	protected MessageFilterI buildWindFilter() {
		switch (this.filterProfile) {
		case NORTH_OPERATIONAL:
			return MeteoFilters.windForRegionWithMinimumSpeed(this.region, 12.0);
		case SOUTH_CROSSWIND:
			return MeteoFilters.windForRegionDirectionWindow(this.region, 8.0, 90.0, 180.0);
		case COAST_GUST:
			return MeteoFilters.coastalGust(this.region, 25.0);
		case NORTH_EXTREME:
		default:
			return MeteoFilters.extremeWind(this.region, 20.0, 35.0);
		}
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
		super.shutdown();
	}
}

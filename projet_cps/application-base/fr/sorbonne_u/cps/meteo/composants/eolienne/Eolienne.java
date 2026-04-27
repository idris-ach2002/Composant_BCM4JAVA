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
	public static final int NB_THREADS = 2;
	public static final int NB_SCHEDULABLE_THREADS = 2;

	private static final AtomicInteger COUNTER = new AtomicInteger(0);

	protected static final String REG_PLUGIN_URI = "eolienne-registration-plugin";
	protected static final String REC_PLUGIN_URI = "eolienne-receiving-plugin";

	protected final TestScenario testScenario;
	protected final String eolId;
	protected final MeteoRegion region;
	protected final String windChannel;
	protected final String alertChannel;
	protected final PositionI eoliennePosition;
	protected final EolienneFilterProfile filterProfile;

	protected RegistrationPlugin regPlugin;
	protected ReceivingPlugin receivingPlugin;

	protected final ArrayList<WindDataI> buffer = new ArrayList<WindDataI>();
	protected final Object stateLock = new Object();
	protected final Object futuresLock = new Object();

	protected double avgX = 0.0;
	protected double avgY = 0.0;
	protected double avgForce = 0.0;
	protected double orientationDeg = 0.0;
	protected volatile boolean shutdownMode = false;

	protected final ArrayList<Future<MessageI>> armedWindFutures = new ArrayList<Future<MessageI>>();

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

	protected Eolienne(String reflectionInboundPortURI, TestScenario testScenario, String eolId, String region,
			String windChannel, String alertChannel, int filterProfile, int wx, int wy) throws Exception {
		this(reflectionInboundPortURI, testScenario, eolId, MeteoRegion.fromString(region), windChannel, alertChannel,
				EolienneFilterProfile.fromLegacyIndex(filterProfile), defaultPositionFor(MeteoRegion.fromString(region)), wx, wy);
	}

	protected Eolienne(String reflectionInboundPortURI, TestScenario testScenario, String eolId, String region,
			String windChannel, String alertChannel, int filterProfile, int positionX, int positionY, int wx, int wy)
			throws Exception {
		this(reflectionInboundPortURI, testScenario, eolId, MeteoRegion.fromString(region), windChannel, alertChannel,
				EolienneFilterProfile.fromLegacyIndex(filterProfile), new Position(positionX, positionY), wx, wy);
	}

	protected Eolienne(String reflectionInboundPortURI, TestScenario testScenario, String eolId, MeteoRegion region,
			String windChannel, String alertChannel, EolienneFilterProfile filterProfile, int positionX, int positionY,
			int wx, int wy) throws Exception {
		this(reflectionInboundPortURI, testScenario, eolId, region, windChannel, alertChannel, filterProfile,
				new Position(positionX, positionY), wx, wy);
	}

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

	private void configureTracer(int wx, int wy) {
		this.getTracer().setTitle(this.getClass().getSimpleName() + " <" + eolId + "> "
				+ this.getReflectionInboundPortURI());
		this.getTracer().setRelativePosition(wx, wy);
		this.toggleTracing();
	}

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

	public void doRegisterFree() {
		try {
			this.regPlugin.register(RegistrationClass.FREE);
			this.traceMessage("[" + eolId + "] registered FREE. position=" + eoliennePosition + "\n");
		} catch (Exception e) {
			this.traceMessage("[" + eolId + "] register FREE failed: " + e + "\n");
		}
	}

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

	public void doSwitchToExtremeWindFilter() {
		try {
			this.receivingPlugin.modifyFilter(this.windChannel, MeteoFilters.extremeWind(this.region, 20.0, 35.0));
			this.traceMessage("[" + eolId + "] modified filter on " + windChannel + " => EXTREME\n");
		} catch (Exception e) {
			this.traceMessage("[" + eolId + "] modify filter failed: " + e + "\n");
		}
	}

	public void doUnsubscribeWind() {
		try {
			this.receivingPlugin.unsubscribe(this.windChannel);
			this.traceMessage("[" + eolId + "] unsubscribed from " + windChannel + "\n");
		} catch (Exception e) {
			this.traceMessage("[" + eolId + "] unsubscribe wind failed: " + e + "\n");
		}
	}

	public void doResubscribeWind() {
		try {
			this.receivingPlugin.subscribe(this.windChannel, buildWindFilter());
			this.traceMessage("[" + eolId + "] resubscribed to " + windChannel + " with base profile\n");
		} catch (Exception e) {
			this.traceMessage("[" + eolId + "] resubscribe wind failed: " + e + "\n");
		}
	}

	protected MessageFilterI buildAlertFilter() {
		return MeteoFilters.alertsForRegion(this.region);
	}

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

	@Override
	public synchronized void finalise() throws Exception {
		super.finalise();
	}

	@Override
	public synchronized void shutdown() throws ComponentShutdownException {
		super.shutdown();
	}
}

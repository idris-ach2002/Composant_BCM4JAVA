package fr.sorbonne_u.cps.meteo.composants.eolienne;

import java.io.Serializable;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Random;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

import fr.sorbonne_u.components.AbstractComponent;
import fr.sorbonne_u.components.exceptions.ComponentShutdownException;
import fr.sorbonne_u.components.utils.tests.TestScenario;
import fr.sorbonne_u.cps.meteo.interfaces.MeteoAlertI;
import fr.sorbonne_u.cps.meteo.interfaces.PositionI;
import fr.sorbonne_u.cps.meteo.interfaces.WindDataI;
import fr.sorbonne_u.cps.meteo.system.Position;
import fr.sorbonne_u.cps.meteo.system.MeteoMessageProperties;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageFilterI;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageFilterI.MultiValuesFilterI;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageI;
import fr.sorbonne_u.cps.pubsub.interfaces.RegistrationCI.RegistrationClass;
import fr.sorbonne_u.cps.pubsub.plugins.RegistrationPlugin;
import fr.sorbonne_u.cps.pubsub.plugins.client.ReceivingPlugin;
import fr.sorbonne_u.cps.pubsub.system.distributed.DistributedBrokerPortURIs;
import fr.sorbonne_u.cps.pubsub.system.MessageFilter;
import fr.sorbonne_u.utils.aclocks.ClocksServer;

/**
 * Eolienne : filtres variés + orientation + arrêt sécurité sur alerte rouge.
 */
public class Eolienne extends AbstractComponent {
	public static final int NB_THREADS = 2;
	public static final int NB_SCHEDULABLE_THREADS = 2;

	private static final AtomicInteger compteur = new AtomicInteger(0);

	protected static final String REG_PLUGIN_URI = "eolienne-registration-plugin";
	protected static final String REC_PLUGIN_URI = "eolienne-receiving-plugin";

	protected final Random rng = new Random();

	private int getNextValue() {
		return compteur.incrementAndGet();
	}

	protected final TestScenario testScenario;
	protected final String eolId;
	protected final String region;
	protected final String windChannel;
	protected final String alertChannel;
	protected final PositionI eoliennePosition;
	protected final int filterProfile;

	protected RegistrationPlugin regPlugin;
	protected ReceivingPlugin receivingPlugin;

	protected final ArrayList<WindDataI> buffer = new ArrayList<>();
	protected final Object stateLock = new Object();
	protected final Object futuresLock = new Object();

	protected double avgX = 0.0;
	protected double avgY = 0.0;
	protected double avgForce = 0.0;
	protected double orientationDeg = 0.0;
	protected volatile boolean shutdownMode = false;

	protected final ArrayList<Future<MessageI>> armedWindFutures = new ArrayList<Future<MessageI>>();
	protected Future<MessageI> armedAlertFuture;

	protected Eolienne() throws Exception {
		super(NB_THREADS, 0);
		this.testScenario = null;
		this.eolId = "E-" + getNextValue();
		this.region = "GENERIC";
		this.windChannel = "channel0";
		this.alertChannel = "channel1";
		this.filterProfile = 0;
		this.eoliennePosition = new Position(rng.nextInt(1000), rng.nextInt(1000));

		this.getTracer().setTitle(this.getClass().getSimpleName() + " <" + eolId + ">");
		this.getTracer().setRelativePosition(3, 0);
		this.toggleTracing();
	}

	protected Eolienne(String reflectionInboundPortURI, TestScenario testScenario, String eolId, String region,
			String windChannel, String alertChannel, int filterProfile, int wx, int wy) throws Exception {
		super(reflectionInboundPortURI, NB_THREADS, NB_SCHEDULABLE_THREADS);
		this.testScenario = testScenario;
		this.eolId = eolId;
		this.region = region;
		this.windChannel = windChannel;
		this.alertChannel = alertChannel;
		this.filterProfile = filterProfile;
		this.eoliennePosition = new Position(rng.nextInt(1000), rng.nextInt(1000));

		this.getTracer().setTitle(this.getClass().getSimpleName() + " <" + eolId + "> " + reflectionInboundPortURI);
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
		this.receivingPlugin.setRegistrationServicesReference(this.regPlugin.getRegistrationServicesReference());

		this.receivingPlugin.setMessageHandler((channel, msg) -> {
			Object payload = (msg == null ? null : msg.getPayload());

			if (payload instanceof WindDataI) {
				WindDataI wd = (WindDataI) payload;
				this.traceMessage("[" + eolId + "] RECV wind on " + channel + " force=" + wd.force() + "\n");
				synchronized (stateLock) {
				if (shutdownMode) {
					this.traceMessage("[" + eolId + "] IGNORE wind (shutdown mode)\n");
					return;
				}
				acceptWindData(wd);
				computeResultingWind();
				}
			} else if (payload instanceof MeteoAlertI) {
				MeteoAlertI a = (MeteoAlertI) payload;
				this.traceMessage("[" + eolId + "] ALERT received on " + channel + ": level="
						+ a.getLevel() + " type=" + a.getAlertType() + "\n");
				if (a.getLevel() == MeteoAlertI.Level.RED) {
					synchronized (stateLock) {
						shutdownMode = true;
					}
					this.traceMessage("[" + eolId + "] >>> PROTECTION MODE ON (shutdown)\n");
				}
			} else {
				this.traceMessage("[" + eolId + "] received payload=" + String.valueOf(payload) + "\n");
			}
		});
	}

	public void acceptWindData(WindDataI data) {
		if (data == null) return;
		synchronized (this.stateLock) {
			this.buffer.add(data);
		}
		this.traceMessage("[" + eolId + "] wind accepted x=" + data.xComponent() + " y=" + data.yComponent()
				+ " force=" + data.force() + "\n");
	}

	public void computeResultingWind() {
		synchronized (this.stateLock) {
			if (buffer.isEmpty()) return;

			double sumX = 0.0, sumY = 0.0;
			for (WindDataI d : buffer) {
				sumX += d.xComponent();
				sumY += d.yComponent();
			}

			this.avgX = sumX / buffer.size();
			this.avgY = sumY / buffer.size();
			this.avgForce = Math.sqrt(this.avgX * this.avgX + this.avgY * this.avgY);

			double angle = Math.toDegrees(Math.atan2(this.avgY, this.avgX));
			if (angle < 0) angle += 360.0;
			this.orientationDeg = angle;

			this.buffer.clear();
		}

		this.traceMessage("[" + eolId + "] resulting wind avgForce=" + avgForce
				+ " orientationDeg=" + orientationDeg + "\n");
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
		MessageFilterI filter = new MessageFilter(
				new MessageFilter.PropertyFilterI[] { new MessageFilter.PropertyFilter(MeteoMessageProperties.LEVEL,
						new MessageFilter.EqualsValueFilter(MeteoAlertI.Level.ORANGE)) },
				null, null);

		this.receivingPlugin.subscribe("channel1", filter);
		this.receivingPlugin.subscribe("channel0", new MessageFilter(new MessageFilter.PropertyFilterI[0], new MessageFilter.PropertiesFilterI[0], new MessageFilter.AnyTimeFilter()));

		Thread.sleep(6000);
	}

	public void doRegisterFree() {
		try {
			this.regPlugin.register(RegistrationClass.FREE);
			this.traceMessage("[" + eolId + "] registered FREE.\n");
		} catch (Exception e) {
			this.traceMessage("[" + eolId + "] register FREE failed: " + e + "\n");
		}
	}

	public void doSubscribe() {
		try {
			MessageFilterI windFilter = buildWindFilter();
			MessageFilterI alertFilter = buildAlertFilter();

			this.receivingPlugin.subscribe(this.windChannel, windFilter);
			this.traceMessage("[" + eolId + "] subscribed wind=" + windChannel + " profile=" + filterProfile + "\n");

			this.receivingPlugin.subscribe(this.alertChannel, alertFilter);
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
				this.traceMessage("[" + eolId + "] armed future " + this.armedWindFutures.size() + " on " + this.windChannel + "\n");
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
			for (int i = 0 ; i < this.armedWindFutures.size() ; i++) {
				Future<MessageI> f = this.armedWindFutures.get(i);
				if (!f.isDone()) {
					this.traceMessage("[" + eolId + "] wind future #" + (i + 1) + " not completed yet\n");
					continue;
				}
				MessageI m = f.get();
				Object p = m == null ? null : m.getPayload();
				this.traceMessage("[" + eolId + "] wind future #" + (i + 1) + " completed payload=" + String.valueOf(p) + "\n");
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
			}
		} catch (Exception e) {
			this.traceMessage("[" + eolId + "] timed wait failed: " + e + "\n");
		}
	}

	public void doSwitchToExtremeWindFilter() {
		try {
			this.receivingPlugin.modifyFilter(this.windChannel, buildExtremeWindFilter());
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
		return new MessageFilter(
				new MessageFilter.PropertyFilterI[] {
						new MessageFilter.PropertyFilter(MeteoMessageProperties.KIND, new MessageFilter.EqualsValueFilter(MeteoMessageProperties.ALERT_KIND)),
						new MessageFilter.PropertyFilter(MeteoMessageProperties.REGION, new MessageFilter.EqualsValueFilter(region)),
						new MessageFilter.PropertyFilter(MeteoMessageProperties.LEVEL,
								new MessageFilter.GreaterOrEqualValueFilter<MeteoAlertI.Level>(MeteoAlertI.Level.ORANGE)) },
				null, null);
	}

	protected MessageFilterI buildExtremeWindFilter() {
		MultiValuesFilterI mv = new WindExtremeMultiFilter(20.0, 35.0);
		return new MessageFilter(
				new MessageFilter.PropertyFilterI[] {
						new MessageFilter.PropertyFilter(MeteoMessageProperties.KIND, new MessageFilter.EqualsValueFilter(MeteoMessageProperties.WIND_KIND)),
						new MessageFilter.PropertyFilter(MeteoMessageProperties.REGION, new MessageFilter.EqualsValueFilter(region)) },
				new MessageFilter.PropertiesFilterI[] { new MessageFilter.PropertiesFilter(mv) },
				null);
	}

	protected MessageFilterI buildWindFilter() {
		switch (this.filterProfile) {
		case 0:
			return new MessageFilter(new MessageFilter.PropertyFilterI[] {
					new MessageFilter.PropertyFilter(MeteoMessageProperties.KIND, new MessageFilter.EqualsValueFilter(MeteoMessageProperties.WIND_KIND)),
					new MessageFilter.PropertyFilter(MeteoMessageProperties.REGION, new MessageFilter.EqualsValueFilter("NORTH")),
					new MessageFilter.PropertyFilter(MeteoMessageProperties.WIND_SPEED,
							new MessageFilter.GreaterOrEqualValueFilter<Double>(12.0)) },
					null, null);
		case 1:
			return new MessageFilter(new MessageFilter.PropertyFilterI[] {
					new MessageFilter.PropertyFilter(MeteoMessageProperties.KIND, new MessageFilter.EqualsValueFilter(MeteoMessageProperties.WIND_KIND)),
					new MessageFilter.PropertyFilter(MeteoMessageProperties.REGION, new MessageFilter.EqualsValueFilter("SOUTH")),
					new MessageFilter.PropertyFilter(MeteoMessageProperties.WIND_SPEED,
							new MessageFilter.GreaterOrEqualValueFilter<Double>(8.0)),
					new MessageFilter.PropertyFilter(MeteoMessageProperties.DIRECTION_DEG,
							new MessageFilter.GreaterOrEqualValueFilter<Double>(90.0)),
					new MessageFilter.PropertyFilter(MeteoMessageProperties.DIRECTION_DEG,
							new MessageFilter.LessOrEqualValueFilter<Double>(180.0)) },
					null, null);
		case 2:
			return new MessageFilter(new MessageFilter.PropertyFilterI[] {
					new MessageFilter.PropertyFilter(MeteoMessageProperties.KIND, new MessageFilter.EqualsValueFilter(MeteoMessageProperties.WIND_KIND)),
					new MessageFilter.PropertyFilter(MeteoMessageProperties.REGION, new MessageFilter.EqualsValueFilter("COAST")),
					new MessageFilter.PropertyFilter(MeteoMessageProperties.GUST,
							new MessageFilter.GreaterOrEqualValueFilter<Double>(25.0)) },
					null, null);
		default:
			MultiValuesFilterI mv = new WindExtremeMultiFilter(20.0, 35.0);
			return new MessageFilter(
					new MessageFilter.PropertyFilterI[] {
							new MessageFilter.PropertyFilter(MeteoMessageProperties.KIND, new MessageFilter.EqualsValueFilter(MeteoMessageProperties.WIND_KIND)),
							new MessageFilter.PropertyFilter(MeteoMessageProperties.REGION, new MessageFilter.EqualsValueFilter("NORTH")) },
					new MessageFilter.PropertiesFilterI[] { new MessageFilter.PropertiesFilter(mv) },
					null);
		}
	}

	public static class WindExtremeMultiFilter implements MultiValuesFilterI {
		private static final long serialVersionUID = 1L;
		private final double minSpeed;
		private final double minGust;

		public WindExtremeMultiFilter(double minSpeed, double minGust) {
			this.minSpeed = minSpeed;
			this.minGust = minGust;
		}

		@Override
		public String[] getNames() {
			return new String[] { MeteoMessageProperties.WIND_SPEED, MeteoMessageProperties.GUST };
		}

		@Override
		public boolean match(Serializable... values) {
			if (values == null || values.length != 2) return false;
			if (!(values[0] instanceof Double) || !(values[1] instanceof Double)) return false;
			double speed = (Double) values[0];
			double gust = (Double) values[1];
			return speed >= minSpeed && gust >= minGust;
		}
	}

	@Override
	public synchronized void finalise() throws Exception {
		try { if (this.isInstalled(REC_PLUGIN_URI + "-" + eolId)) this.uninstallPlugin(REC_PLUGIN_URI + "-" + eolId); } catch (Exception ignore) {}
		try { if (this.isInstalled(REG_PLUGIN_URI + "-" + eolId)) this.uninstallPlugin(REG_PLUGIN_URI + "-" + eolId); } catch (Exception ignore) {}
		super.finalise();
	}

	@Override
	public synchronized void shutdown() throws ComponentShutdownException {
		super.shutdown();
	}
}

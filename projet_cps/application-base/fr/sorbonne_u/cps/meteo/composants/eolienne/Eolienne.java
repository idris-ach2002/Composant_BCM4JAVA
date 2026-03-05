package fr.sorbonne_u.cps.meteo.composants.eolienne;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;

import fr.sorbonne_u.components.AbstractComponent;
import fr.sorbonne_u.components.exceptions.ComponentShutdownException;
import fr.sorbonne_u.components.utils.tests.TestScenario;
import fr.sorbonne_u.cps.meteo.interfaces.MeteoAlertI;
import fr.sorbonne_u.cps.meteo.interfaces.PositionI;
import fr.sorbonne_u.cps.meteo.interfaces.WindDataI;
import fr.sorbonne_u.cps.meteo.system.Position;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageFilterI;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageFilterI.MultiValuesFilterI;
import fr.sorbonne_u.cps.pubsub.interfaces.RegistrationCI.RegistrationClass;
import fr.sorbonne_u.cps.pubsub.plugins.RegistrationPlugin;
import fr.sorbonne_u.cps.pubsub.plugins.client.ReceivingPlugin;
import fr.sorbonne_u.cps.pubsub.system.MessageFilter;
import fr.sorbonne_u.cps.pubsub.system.MessageFilter.ComparableValueFilter;
import fr.sorbonne_u.cps.pubsub.system.MessageFilter.ComparableValueFilter.Operator;
import fr.sorbonne_u.utils.aclocks.ClocksServer;

/**
 * Eolienne : subscribe avec filtres variés + traitement (orientation + shutdown sur RED).
 * Compatible tests temporisés (TestScenario).
 */
public class Eolienne extends AbstractComponent {
	public static final int NB_THREADS = 1;
	public static final int NB_SCHEDULABLE_THREADS = 1;

	private static final AtomicInteger compteur = new AtomicInteger(0);

	protected static final String REG_PLUGIN_URI = "eolienne-registration-plugin";
	protected static final String REC_PLUGIN_URI = "eolienne-receiving-plugin";
	
	protected final Random rng = new Random();

	private int getNextValue() { return compteur.incrementAndGet(); }

	protected final TestScenario testScenario;  // null => mode classique
	protected final String eolId;
	protected final String region;
	protected final String windChannel;
	protected final String alertChannel;
	protected final PositionI eoliennePosition;
	protected final int filterProfile; // 0..3 (diversité)

	protected RegistrationPlugin regPlugin;
	protected ReceivingPlugin receivingPlugin;

	protected final ArrayList<WindDataI> buffer = new ArrayList<>();

	// état interne
	protected double avgX = 0.0;
	protected double avgY = 0.0;
	protected double avgForce = 0.0;
	protected double orientationDeg = 0.0;
	protected volatile boolean shutdownMode = false;

	// classique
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

	// temporisé
	protected Eolienne(
			String reflectionInboundPortURI,
			TestScenario testScenario,
			String eolId,
			String region,
			String windChannel,
			String alertChannel,
			int filterProfile,
			int wx,
			int wy) throws Exception
	{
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

		// handler : traitement automatique dès réception
		this.receivingPlugin.setMessageHandler((channel, msg) -> {
			Object payload = (msg == null ? null : msg.getPayload());

			if (payload instanceof WindDataI) {
				if (shutdownMode) {
					this.traceMessage("[" + eolId + "] IGNORE wind (shutdown mode)\n");
					return;
				}
				acceptWindData((WindDataI) payload);
				computeResultingWind();
			} else if (payload instanceof MeteoAlertI) {
				MeteoAlertI a = (MeteoAlertI) payload;
				this.traceMessage("[" + eolId + "] ALERT received: level=" + a.getLevel() + " type=" + a.getAlertType() + "\n");
				if (a.getLevel() == MeteoAlertI.Level.RED) {
					shutdownMode = true;
					this.traceMessage("[" + eolId + "] >>> PROTECTION MODE ON (shutdown)\n");
				}
			} else {
				this.traceMessage("[" + eolId + "] received payload=" + String.valueOf(payload) + "\n");
			}
		});
	}

	// ---------------------------------------------------------------------
	// Domain logic
	// ---------------------------------------------------------------------

	public void acceptWindData(WindDataI data) {
		if (data == null) return;
		this.buffer.add(data);
		this.traceMessage("[" + eolId + "] wind accepted x=" + data.xComponent() + " y=" + data.yComponent() + " force=" + data.force() + "\n");
	}

	public void computeResultingWind() {
		if (buffer.isEmpty()) return;

		double sumX = 0.0, sumY = 0.0;
		for (WindDataI d : buffer) { sumX += d.xComponent(); sumY += d.yComponent(); }

		this.avgX = sumX / buffer.size();
		this.avgY = sumY / buffer.size();
		this.avgForce = Math.sqrt(this.avgX * this.avgX + this.avgY * this.avgY);

		// orientation (0..360)
		double angle = Math.toDegrees(Math.atan2(this.avgY, this.avgX));
		if (angle < 0) angle += 360.0;
		this.orientationDeg = angle;

		this.buffer.clear();

		this.traceMessage("[" + eolId + "] resulting wind avgForce=" + avgForce + " orientationDeg=" + orientationDeg + "\n");
	}

	// ---------------------------------------------------------------------
	// Life cycle
	// ---------------------------------------------------------------------

	@Override
	public synchronized void execute() throws Exception {
		super.execute();

		installBasePluginsIfNeeded();

		if (this.testScenario != null) {
			this.initialiseClock(ClocksServer.STANDARD_INBOUNDPORT_URI, this.testScenario.getClockURI());
			this.executeTestScenario(this.testScenario);
			return;
		}

		// classique (ancien scénario)
		this.regPlugin.register(RegistrationClass.FREE);

		// exemple : filtre ORANGE sur channel1 + accepte tout sur channel0
		MessageFilterI filter = new MessageFilter(
				new MessageFilter.PropertyFilterI[] {
						new MessageFilter.PropertyFilter("level", new MessageFilter.EqualsValueFilter(MeteoAlertI.Level.ORANGE))
				},
				null,
				null);

		this.receivingPlugin.subscribe("channel1", filter);
		this.receivingPlugin.subscribe("channel0", new MessageFilter(null, null, null));

		Thread.sleep(6000);
	}

	// ---------------------------------------------------------------------
	// Test actions
	// ---------------------------------------------------------------------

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

	// ---------------------------------------------------------------------
	// Filters (diversité)
	// ---------------------------------------------------------------------

	protected MessageFilterI buildAlertFilter() {
		// alertes de ma region, niveau >= ORANGE
		return new MessageFilter(
				new MessageFilter.PropertyFilterI[] {
						new MessageFilter.PropertyFilter("kind", new MessageFilter.EqualsValueFilter("alert")),
						new MessageFilter.PropertyFilter("region", new MessageFilter.EqualsValueFilter(region)),
						new MessageFilter.PropertyFilter("level",
								new MessageFilter.ComparableValueFilter<MeteoAlertI.Level>(MeteoAlertI.Level.ORANGE, Operator.GREATER_OR_EQUAL))
				},
				null,
				null);
	}

	protected MessageFilterI buildWindFilter() {
		// Tous les filtres incluent kind=wind (sinon tu filtres “tout et n’importe quoi”)
		switch (this.filterProfile) {

		// 0) NORTH_SPEED: region=NORTH && windSpeed>=12
		case 0:
			return new MessageFilter(
					new MessageFilter.PropertyFilterI[] {
							new MessageFilter.PropertyFilter("kind", new MessageFilter.EqualsValueFilter("wind")),
							new MessageFilter.PropertyFilter("region", new MessageFilter.EqualsValueFilter("NORTH")),
							new MessageFilter.PropertyFilter("windSpeed", new ComparableValueFilter<Double>(12.0, Operator.GREATER_OR_EQUAL))
					},
					null, null);

		// 1) SOUTH_DIRECTION: region=SOUTH && windSpeed>=8 && 90<=dir<=180
		case 1:
			return new MessageFilter(
					new MessageFilter.PropertyFilterI[] {
							new MessageFilter.PropertyFilter("kind", new MessageFilter.EqualsValueFilter("wind")),
							new MessageFilter.PropertyFilter("region", new MessageFilter.EqualsValueFilter("SOUTH")),
							new MessageFilter.PropertyFilter("windSpeed", new ComparableValueFilter<Double>(8.0, Operator.GREATER_OR_EQUAL)),
							new MessageFilter.PropertyFilter("directionDeg", new ComparableValueFilter<Double>(90.0, Operator.GREATER_OR_EQUAL)),
							new MessageFilter.PropertyFilter("directionDeg", new ComparableValueFilter<Double>(180.0, Operator.LESS_OR_EQUAL))
					},
					null, null);

		// 2) COAST_GUST: region=COAST && gust>=25
		case 2:
			return new MessageFilter(
					new MessageFilter.PropertyFilterI[] {
							new MessageFilter.PropertyFilter("kind", new MessageFilter.EqualsValueFilter("wind")),
							new MessageFilter.PropertyFilter("region", new MessageFilter.EqualsValueFilter("COAST")),
							new MessageFilter.PropertyFilter("gust", new ComparableValueFilter<Double>(25.0, Operator.GREATER_OR_EQUAL))
					},
					null, null);

		// 3) EXTREME_MULTI: multi-filtre windSpeed>=20 && gust>=35 (sur toutes régions)
		default:
			MultiValuesFilterI mv = new WindExtremeMultiFilter(20.0, 35.0);
			return new MessageFilter(
					new MessageFilter.PropertyFilterI[] {
							new MessageFilter.PropertyFilter("kind", new MessageFilter.EqualsValueFilter("wind"))
					},
					new MessageFilter.PropertiesFilterI[] {
							new MessageFilter.PropertiesFilter(mv)
					},
					null);
		}
	}

	// Multi-filtre : windSpeed + gust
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
			return new String[] { "windSpeed", "gust" };
		}

		@Override
		public boolean match(Serializable... values) {
			if (values == null || values.length != 2) return false;
			if (!(values[0] instanceof Double) || !(values[1] instanceof Double)) return false;
			double speed = (Double) values[0];
			double gust  = (Double) values[1];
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
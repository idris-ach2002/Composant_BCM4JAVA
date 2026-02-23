package fr.sorbonne_u.cps.meteo.composants.eolienne;

import java.util.ArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import fr.sorbonne_u.components.AbstractComponent;
import fr.sorbonne_u.components.exceptions.ComponentShutdownException;
import fr.sorbonne_u.components.utils.tests.TestScenario;
import fr.sorbonne_u.cps.meteo.interfaces.WindDataI;
import fr.sorbonne_u.cps.pubsub.plugins.RegistrationPlugin;
import fr.sorbonne_u.cps.pubsub.plugins.client.ReceivingPlugin;
import fr.sorbonne_u.exceptions.PreconditionException;
import fr.sorbonne_u.utils.aclocks.ClocksServer;

/**
 * Eolienne subscribes to channels and receives messages from the broker.
 *
 * Refactor "with plug-ins".
 */
public class Eolienne extends AbstractComponent {
	public static final int NB_THREADS = 1;
	public static final int	NB_SCHEDULABLE_THREADS = 1;

	private static final AtomicInteger compteur = new AtomicInteger(0);

	protected static final String REG_PLUGIN_URI = "eolienne-registration-plugin";
	protected static final String REC_PLUGIN_URI = "eolienne-receiving-plugin";

	private int getNextValue() { return compteur.incrementAndGet(); }

	protected RegistrationPlugin regPlugin;
	protected ReceivingPlugin receivingPlugin;

	protected final ArrayList<WindDataI> buffer = new ArrayList<>();

	// Résultante vent (vecteur moyen)
	protected double avgX = 0.0;
	protected double avgY = 0.0;
	protected double avgForce = 0.0;
	protected TestScenario testScenario;

	protected Eolienne() throws Exception {
		super(NB_THREADS, NB_SCHEDULABLE_THREADS);
		this.getTracer().setTitle(this.getClass().getSimpleName() + " <" + getNextValue() + ">");
		this.getTracer().setRelativePosition(3, 0);
		this.toggleTracing();
	}
	
	protected Eolienne(String reflectionInboundPortURI, TestScenario testScenario, int wx, int wy) throws Exception{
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

	// ---------------------------------------------------------------------
	// Eolienne domain logic
	// ---------------------------------------------------------------------

	public void acceptWindData(WindDataI data) {
		if (data == null) return;
		this.buffer.add(data);

		this.traceMessage(
			"Eolienne accepted wind data: pos=" + data.getPosition()
			+ " x=" + data.xComponent()
			+ " y=" + data.yComponent()
			+ " force=" + data.force()
			+ "\n"
		);
	}

	public void computeResultingWind() {
		if (buffer.isEmpty()) return;

		double sumX = 0.0;
		double sumY = 0.0;

		for (WindDataI d : buffer) {
			sumX += d.xComponent();
			sumY += d.yComponent();
		}

		this.avgX = sumX / buffer.size();
		this.avgY = sumY / buffer.size();
		this.avgForce = Math.sqrt(this.avgX * this.avgX + this.avgY * this.avgY);

		this.buffer.clear();

		this.traceMessage(
			"Eolienne resulting wind: avgX=" + this.avgX
			+ " avgY=" + this.avgY
			+ " avgForce=" + this.avgForce
			+ "\n"
		);
	}

	// ---------------------------------------------------------------------
	// Life cycle
	// ---------------------------------------------------------------------
	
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
	
	protected RegistrationPlugin getRegistrationPluginReference() {
		return this.regPlugin;
	}
	
	protected ReceivingPlugin getReceivingPluginReference() {
		return this.receivingPlugin;
	}

	/*@Override
	public synchronized void execute() throws Exception {
		super.execute();

		// 1) Install registration + receiving plug-ins.
		this.regPlugin = new RegistrationPlugin();
		this.regPlugin.setPluginURI(REG_PLUGIN_URI);
		this.installPlugin(this.regPlugin);

		this.receivingPlugin = new ReceivingPlugin();
		this.receivingPlugin.setPluginURI(REC_PLUGIN_URI);
		this.installPlugin(this.receivingPlugin);

		this.traceMessage("Eolienne init. receivingInURI=" +
				this.receivingPlugin.getReceivingInboundPortURI() + "\n");

		// Wire plug-ins together.
		this.regPlugin.setReceptionPortURI(this.receivingPlugin.getReceptionPortURI());
		this.receivingPlugin.setRegistrationServicesReference(
				this.regPlugin.getRegistrationServicesReference());

		// Define message handler (polymorphic: ONLY here, not in the inbound port)
		this.receivingPlugin.setMessageHandler((channel, msg) -> {
			Object payload = (msg == null ? null : msg.getPayload());

			this.traceMessage(
				"Eolienne received on " + channel + ": payload="
				+ (payload == null ? "null" : payload.getClass().getSimpleName())
				+ "\n"
			);

			if (payload instanceof WindDataI) {
				acceptWindData((WindDataI) payload);
				computeResultingWind();
			} else if (payload instanceof MeteoAlertI) {
				MeteoAlertI a = (MeteoAlertI) payload;
				this.traceMessage(
					"Eolienne got alert: type=" + a.getAlertType()
					+ " level=" + a.getLevel()
					+ " start=" + a.getStartTime()
					+ " duration=" + a.getDuration()
					+ "\n"
				);
			} else {
				this.traceMessage("Eolienne ignored payload=" + String.valueOf(payload) + "\n");
			}
		});

		// 2) Register and subscribe.
		this.regPlugin.register(RegistrationClass.FREE);
		this.traceMessage("Eolienne registered. brokerPublishingURI=" +
				this.regPlugin.getBrokerPublishingInboundURI() + "\n");

		// Filter: only ORANGE alerts (property "level" must match what publisher sets)
		MessageFilterI filter = new MessageFilter(
			new MessageFilter.PropertyFilterI[] {
				new MessageFilter.PropertyFilter(
					"level",
					new MessageFilter.EqualsValueFilter(MeteoAlertI.Level.ORANGE)
				)
			},
			null,
			null
		);

		this.receivingPlugin.subscribe("channel1", filter);
		// Le contrat de RegistrationCI indique filter != null.
		// Un filtre "vide" accepte tout et reste conforme.
		this.receivingPlugin.subscribe("channel0", new MessageFilter(null, null, null));
		this.traceMessage("Eolienne subscribed to channel0 + channel1 (filter on ORANGE).\n");

		// Keep alive long enough to receive.
		Thread.sleep(6000);
	}*/

	@Override
	public synchronized void finalise() throws Exception {
		try { if (this.isInstalled(REC_PLUGIN_URI)) this.uninstallPlugin(REC_PLUGIN_URI); } catch (Exception ignore) {}
		try { if (this.isInstalled(REG_PLUGIN_URI)) this.uninstallPlugin(REG_PLUGIN_URI); } catch (Exception ignore) {}
		super.finalise();
	}

	@Override
	public synchronized void shutdown() throws ComponentShutdownException {
		super.shutdown();
	}
}

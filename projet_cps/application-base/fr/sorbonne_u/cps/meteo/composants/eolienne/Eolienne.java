package fr.sorbonne_u.cps.meteo.composants.eolienne;

import java.util.ArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import fr.sorbonne_u.components.AbstractComponent;
import fr.sorbonne_u.components.exceptions.ComponentShutdownException;
import fr.sorbonne_u.cps.meteo.composants.plugins.RegistrationPlugin;
import fr.sorbonne_u.cps.meteo.composants.plugins.client.ReceivingPlugin;
import fr.sorbonne_u.cps.meteo.interfaces.MeteoAlertI;
import fr.sorbonne_u.cps.meteo.interfaces.WindDataI;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageFilterI;
import fr.sorbonne_u.cps.pubsub.interfaces.RegistrationCI.RegistrationClass;
import fr.sorbonne_u.cps.pubsub.system.MessageFilter;

/**
 * Eolienne subscribes to channels and receives messages from the broker.
 *
 * Refactor "with plug-ins".
 */
public class Eolienne extends AbstractComponent {
	public static final int NB_THREADS = 1;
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

	protected Eolienne() throws Exception {
		super(NB_THREADS, 0);
		this.getTracer().setTitle(this.getClass().getSimpleName() + " <" + getNextValue() + ">");
		this.getTracer().setRelativePosition(3, 0);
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
	}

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

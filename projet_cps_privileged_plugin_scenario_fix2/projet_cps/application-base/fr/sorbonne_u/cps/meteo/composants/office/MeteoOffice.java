package fr.sorbonne_u.cps.meteo.composants.office;

import java.time.Duration;
import java.time.Instant;
import java.util.Hashtable;
import java.util.concurrent.atomic.AtomicInteger;

import fr.sorbonne_u.components.AbstractComponent;
import fr.sorbonne_u.components.exceptions.ComponentShutdownException;
import fr.sorbonne_u.cps.meteo.composants.plugins.PublishingPlugin;
import fr.sorbonne_u.cps.meteo.composants.plugins.RegistrationPlugin;
import fr.sorbonne_u.cps.meteo.composants.plugins.client.ReceivingPlugin;
import fr.sorbonne_u.cps.meteo.interfaces.MeteoAlertI;
import fr.sorbonne_u.cps.meteo.interfaces.RegionI;
import fr.sorbonne_u.cps.meteo.system.MeteoAlert;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageI;
import fr.sorbonne_u.cps.pubsub.interfaces.RegistrationCI.RegistrationClass;
import fr.sorbonne_u.cps.pubsub.system.Message;

public class MeteoOffice extends AbstractComponent {
	public static final int NB_THREADS = 1;
	private static final AtomicInteger compteur = new AtomicInteger(0);

	protected static final String REG_PLUGIN_URI = "meteo-office-registration-plugin";
	protected static final String REC_PLUGIN_URI = "meteo-office-receiving-plugin";
	protected static final String PUB_PLUGIN_URI = "meteo-office-publication-plugin";

	private int getNextValue() { return compteur.incrementAndGet(); }

	protected RegistrationPlugin regPlugin;
	protected ReceivingPlugin receivingPlugin;
	protected PublishingPlugin pubPlugin;
	


	protected MeteoOffice() throws Exception {
		super(NB_THREADS, 0);
		this.getTracer().setTitle(this.getClass().getSimpleName() + " <" + getNextValue() + ">" );
		this.getTracer().setRelativePosition(2, 0);
		this.toggleTracing();
	}

	@Override
	public synchronized void execute() throws Exception {
		super.execute();

		this.regPlugin = new RegistrationPlugin();
		this.regPlugin.setPluginURI(REG_PLUGIN_URI);
		this.installPlugin(this.regPlugin);

		this.receivingPlugin = new ReceivingPlugin();
		this.receivingPlugin.setPluginURI(REC_PLUGIN_URI);
		this.installPlugin(this.receivingPlugin);

		this.traceMessage("MeteoOffice init. receivingInURI=" +
				this.receivingPlugin.getReceivingInboundPortURI() + "\n");

		this.regPlugin.setReceptionPortURI(this.receivingPlugin.getReceptionPortURI());
		this.receivingPlugin.setRegistrationServicesReference(this.regPlugin.getRegistrationServicesReference());

		this.regPlugin.register(RegistrationClass.FREE);
		String brokerPubURI = this.regPlugin.getBrokerPublishingInboundURI();
		this.traceMessage("MeteoOffice registered. brokerPublishingURI=" + brokerPubURI + "\n");

		this.pubPlugin = new PublishingPlugin();
		this.pubPlugin.setPluginURI(PUB_PLUGIN_URI);
		this.pubPlugin.setBrokerPublishingInboundURI(brokerPubURI);
		this.pubPlugin.setReceptionPortURI(this.receivingPlugin.getReceptionPortURI());
		this.pubPlugin.setRegistrationServicesReference(this.regPlugin.getRegistrationServicesReference());
		this.installPlugin(this.pubPlugin);

		this.traceMessage("MeteoOffice connected to broker publishing port.\n");

		Thread.sleep(2500);

		// Build a valid MeteoAlert
		RegionI dummyRegion = new RegionI() {
			private static final long serialVersionUID = 1L;
			@Override public boolean in(fr.sorbonne_u.cps.meteo.interfaces.PositionI p) { return true; }
			@Override public String toString() { return "ALL"; }
		};

		MeteoAlertI alert = new MeteoAlert(
				MeteoAlertI.AlterType.STORM,
				MeteoAlertI.Level.ORANGE,
				new RegionI[] { dummyRegion, dummyRegion },
				Instant.now(),
				Duration.ofMinutes(30));

		Hashtable<String, java.io.Serializable> props = new Hashtable<>();
		props.put("level", MeteoAlertI.Level.ORANGE);

		MessageI msg = new Message((java.io.Serializable) alert, props, Instant.now());

		this.traceMessage("MeteoOffice publishing alert on channel1 level=ORANGE\n");
		this.pubPlugin.publish("channel1", msg);

		Thread.sleep(1500);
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

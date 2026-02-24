package fr.sorbonne_u.cps.meteo.composants.office;

import java.time.Duration;
import java.time.Instant;
import java.util.Hashtable;
import java.util.concurrent.atomic.AtomicInteger;

import fr.sorbonne_u.components.AbstractComponent;
import fr.sorbonne_u.components.exceptions.ComponentShutdownException;
import fr.sorbonne_u.components.utils.tests.TestScenario;
import fr.sorbonne_u.cps.meteo.interfaces.MeteoAlertI;
import fr.sorbonne_u.cps.meteo.interfaces.RegionI;
import fr.sorbonne_u.cps.meteo.system.MeteoAlert;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownChannelException;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageI;
import fr.sorbonne_u.cps.pubsub.interfaces.RegistrationCI.RegistrationClass;
import fr.sorbonne_u.cps.pubsub.plugins.PublishingPlugin;
import fr.sorbonne_u.cps.pubsub.plugins.RegistrationPlugin;
import fr.sorbonne_u.cps.pubsub.plugins.client.ReceivingPlugin;
import fr.sorbonne_u.cps.pubsub.system.Message;
import fr.sorbonne_u.utils.aclocks.ClocksServer;

/**
 * MeteoOffice publie des alertes. Version compatible tests temporisés (TestScenario)
 * sans créer de classe "Timed*".
 */
public class MeteoOffice extends AbstractComponent {
	public static final int NB_THREADS = 1;
	public static final int NB_SCHEDULABLE_THREADS = 1;

	private static final AtomicInteger compteur = new AtomicInteger(0);

	protected static final String REG_PLUGIN_URI = "meteo-office-registration-plugin";
	protected static final String REC_PLUGIN_URI = "meteo-office-receiving-plugin";
	protected static final String PUB_PLUGIN_URI = "meteo-office-publication-plugin";

	private int getNextValue() { return compteur.incrementAndGet(); }

	protected final TestScenario testScenario;  // null => mode classique
	protected final String officeId;
	protected final String region;
	protected final String alertChannel;

	protected RegistrationPlugin regPlugin;
	protected ReceivingPlugin receivingPlugin;
	protected PublishingPlugin pubPlugin;

	// classique
	protected MeteoOffice() throws Exception {
		super(NB_THREADS, 0);
		this.testScenario = null;
		this.officeId = "O-" + getNextValue();
		this.region = "GENERIC";
		this.alertChannel = "channel1";

		this.getTracer().setTitle(this.getClass().getSimpleName() + " <" + officeId + ">" );
		this.getTracer().setRelativePosition(2, 0);
		this.toggleTracing();
	}

	// temporisé
	protected MeteoOffice(
			String reflectionInboundPortURI,
			TestScenario testScenario,
			String officeId,
			String region,
			String alertChannel,
			int wx,
			int wy) throws Exception
	{
		super(reflectionInboundPortURI, NB_THREADS, NB_SCHEDULABLE_THREADS);
		this.testScenario = testScenario;
		this.officeId = officeId;
		this.region = region;
		this.alertChannel = alertChannel;

		this.getTracer().setTitle(this.getClass().getSimpleName() + " <" + officeId + "> " + reflectionInboundPortURI);
		this.getTracer().setRelativePosition(wx, wy);
		this.toggleTracing();
	}

	private void installBasePluginsIfNeeded() throws Exception {
		if (this.regPlugin == null) {
			this.regPlugin = new RegistrationPlugin();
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

		// classique
		this.regPlugin.register(RegistrationClass.FREE);
		String brokerPubURI = this.regPlugin.getBrokerPublishingInboundURI();

		this.pubPlugin = new PublishingPlugin();
		this.pubPlugin.setPluginURI(PUB_PLUGIN_URI);
		this.pubPlugin.setBrokerPublishingInboundURI(brokerPubURI);
		this.pubPlugin.setReceptionPortURI(this.receivingPlugin.getReceptionPortURI());
		this.pubPlugin.setRegistrationServicesReference(this.regPlugin.getRegistrationServicesReference());
		this.installPlugin(this.pubPlugin);

		Thread.sleep(2500);

		doPublishAlert(MeteoAlertI.AlterType.STORM, MeteoAlertI.Level.ORANGE, 30);
		Thread.sleep(1500);
	}

	// -------------------- Test actions --------------------

	public void doRegisterFree() {
		try {
			this.regPlugin.register(RegistrationClass.FREE);
			this.traceMessage("[" + officeId + "] registered FREE, brokerPubURI=" + this.regPlugin.getBrokerPublishingInboundURI() + "\n");
		} catch (Exception e) {
			this.traceMessage("[" + officeId + "] register FREE failed: " + e + "\n");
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
			this.installPlugin(this.pubPlugin);
			this.traceMessage("[" + officeId + "] PublishingPlugin installed (channel=" + alertChannel + ").\n");
		} catch (Exception e) {
			this.traceMessage("[" + officeId + "] install PublishingPlugin failed: " + e + "\n");
		}
	}

	public void doPublishAlert(MeteoAlertI.AlterType type, MeteoAlertI.Level level, long durationMinutes) {
		try {
			RegionI dummyRegion = new RegionI() {
				private static final long serialVersionUID = 1L;
				@Override public boolean in(fr.sorbonne_u.cps.meteo.interfaces.PositionI p) { return true; }
				@Override public String toString() { return region; }
			};

			MeteoAlertI alert = new MeteoAlert(
					type,
					level,
					new RegionI[] { dummyRegion },
					Instant.now(),
					Duration.ofMinutes(durationMinutes));

			Hashtable<String, java.io.Serializable> props = new Hashtable<>();
			props.put("kind", "alert");
			props.put("officeId", this.officeId);
			props.put("region", this.region);
			props.put("level", level);
			props.put("alertType", type);

			MessageI msg = new Message((java.io.Serializable) alert, props, Instant.now());

			this.traceMessage("[" + officeId + "] publish alert on " + alertChannel
					+ " level=" + level + " type=" + type + " durationMin=" + durationMinutes + "\n");

			this.pubPlugin.publish(this.alertChannel, msg);
		} catch (UnknownChannelException e) {
			this.traceMessage("[" + officeId + "] publish refused (UnknownChannel): " + alertChannel + "\n");
		} catch (Exception e) {
			this.traceMessage("[" + officeId + "] publish failed: " + e + "\n");
		}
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
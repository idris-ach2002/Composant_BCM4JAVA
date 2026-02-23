package fr.sorbonne_u.cps.meteo.composants.office;

import java.util.concurrent.atomic.AtomicInteger;

import fr.sorbonne_u.components.AbstractComponent;
import fr.sorbonne_u.components.exceptions.ComponentShutdownException;
import fr.sorbonne_u.components.utils.tests.TestScenario;
import fr.sorbonne_u.cps.pubsub.plugins.PublishingPlugin;
import fr.sorbonne_u.cps.pubsub.plugins.RegistrationPlugin;
import fr.sorbonne_u.cps.pubsub.plugins.client.ReceivingPlugin;
import fr.sorbonne_u.exceptions.PreconditionException;
import fr.sorbonne_u.utils.aclocks.ClocksServer;

public class MeteoOffice extends AbstractComponent {
	public static final int NB_THREADS = 1;
	public static final int	NB_SCHEDULABLE_THREADS = 1;

	private static final AtomicInteger compteur = new AtomicInteger(0);

	protected static final String REG_PLUGIN_URI = "meteo-office-registration-plugin";
	protected static final String REC_PLUGIN_URI = "meteo-office-receiving-plugin";
	protected static final String PUB_PLUGIN_URI = "meteo-office-publication-plugin";

	private int getNextValue() { return compteur.incrementAndGet(); }

	protected RegistrationPlugin regPlugin;
	protected ReceivingPlugin receivingPlugin;
	protected PublishingPlugin pubPlugin;
	protected TestScenario testScenario;
	


	protected MeteoOffice() throws Exception {
		super(NB_THREADS, NB_SCHEDULABLE_THREADS);
		this.getTracer().setTitle(this.getClass().getSimpleName() + " <" + getNextValue() + ">" );
		this.getTracer().setRelativePosition(2, 0);
		this.toggleTracing();
	}
	
	protected MeteoOffice(String reflectionInboundPortURI, TestScenario testScenario, int wx, int wy) throws Exception{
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
	
	protected RegistrationPlugin getRegistrationPluginReference() {
		return this.regPlugin;
	}
	
	protected ReceivingPlugin getReceivingPluginReference() {
		return this.receivingPlugin;
	}
	
	protected PublishingPlugin getPublishingPluginReference() {
		return this.pubPlugin;
	}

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
	
	/*@Override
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
	}*/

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

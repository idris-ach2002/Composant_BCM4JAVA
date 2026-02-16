package fr.sorbonne_u.cps.meteo.composants.office;

import java.io.Serializable;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicInteger;

import fr.sorbonne_u.components.AbstractComponent;
import fr.sorbonne_u.components.AbstractPort;
import fr.sorbonne_u.components.annotations.OfferedInterfaces;
import fr.sorbonne_u.components.annotations.RequiredInterfaces;
import fr.sorbonne_u.components.exceptions.ComponentShutdownException;
import fr.sorbonne_u.components.exceptions.ComponentStartException;
import fr.sorbonne_u.cps.meteo.composants.common.ClientOutboundPort;
import fr.sorbonne_u.cps.meteo.composants.common.PrintingReceivingInboundPort;
import fr.sorbonne_u.cps.meteo.interfaces.MeteoAlertI;
import fr.sorbonne_u.cps.meteo.interfaces.RegionI;
import fr.sorbonne_u.cps.meteo.system.MeteoAlert;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageI;
import fr.sorbonne_u.cps.pubsub.interfaces.PublishingCI;
import fr.sorbonne_u.cps.pubsub.interfaces.ReceivingCI;
import fr.sorbonne_u.cps.pubsub.interfaces.RegistrationCI;
import fr.sorbonne_u.cps.pubsub.interfaces.RegistrationCI.RegistrationClass;
import fr.sorbonne_u.cps.pubsub.system.Message;
import fr.sorbonne_u.cps.pubsub.system.broker.Broker;
import fr.sorbonne_u.cps.pubsub.system.broker.PublishingConnector;
import fr.sorbonne_u.cps.pubsub.system.broker.RegistrationConnector;
import fr.sorbonne_u.cps.pubsub.system.ports.RegistrationOutboundPort;

@OfferedInterfaces(offered = {ReceivingCI.class})
@RequiredInterfaces(required = {RegistrationCI.class, PublishingCI.class})
public class MeteoOffice extends AbstractComponent {
	public static final int NB_THREADS = 1;
	private static AtomicInteger compteur = new AtomicInteger(0);
	
	private int getNextValue() {return compteur.incrementAndGet();};

	private final PrintingReceivingInboundPort receivingIn;
	private final String receivingInURI;

	private final RegistrationOutboundPort regOut;
	private final String regOutURI;

	private final ClientOutboundPort pubOut;
	private final String pubOutURI;

	private static final String
			alert_type = "alert",
			alert_level = "level",
			alert_concerned_regions = "regions",
			alert_duration = "duration",
			alert_start = "startTime";

	protected MeteoOffice(int nbThreads, int nbSchedulableThreads) throws Exception {
		super(NB_THREADS, 0);

		this.receivingInURI = AbstractPort.generatePortURI();
		this.receivingIn = new PrintingReceivingInboundPort(receivingInURI, this);
		this.receivingIn.publishPort();

		this.regOutURI = AbstractPort.generatePortURI();
		this.regOut = new RegistrationOutboundPort(regOutURI, this);
		this.regOut.publishPort();

		this.pubOutURI = AbstractPort.generatePortURI();
		this.pubOut = new ClientOutboundPort(pubOutURI, this);
		this.pubOut.publishPort();
		
		this.getTracer().setTitle(this.getClass().getSimpleName() + " <" + getNextValue()+">") ;
		this.getTracer().setRelativePosition(2, 0);
		this.toggleTracing();
		this.traceMessage("MeteoOffice init. receivingInURI=" + receivingInURI + "\n");
	}

	@Override
	public synchronized void start() {
		try {
			super.start();
		} catch (ComponentStartException e) {
			e.printStackTrace();
		}

		try {
			this.doPortConnection(
					this.regOut.getPortURI(),
					Broker.registrationPortURI(),
					RegistrationConnector.class.getCanonicalName());
		} catch (Exception e) {
			e.printStackTrace();
		}

		// Registration + publishing connection are performed in execute() so that
		// subscribers (Eoliennes) can register+subscribe first.
	}

	@Override
	public synchronized void execute() throws Exception {
		super.execute();

		// Give subscribers time to register + subscribe.
		Thread.sleep(2500);

		String brokerPublishingURI = this.regOut.register(this.receivingInURI, RegistrationClass.FREE);
		this.traceMessage("MeteoOffice registered. brokerPublishingURI=" + brokerPublishingURI + "\n");

		this.doPortConnection(
				this.pubOut.getPortURI(),
				brokerPublishingURI,
				PublishingConnector.class.getCanonicalName());
		this.traceMessage("MeteoOffice connected to broker publishing port.\n");

		MeteoAlertI alert = new MeteoAlert(
				MeteoAlertI.AlterType.STORM,
				MeteoAlertI.Level.ORANGE,
				new RegionI[] {},
				Instant.now(),
				Duration.ofMinutes(30)
		);

		MessageI mes = new Message(alert, Instant.now());
		mes.putProperty(alert_type, (Serializable) alert.getAlertType());
		mes.putProperty(alert_level, (Serializable) alert.getLevel());
		mes.putProperty(alert_concerned_regions, alert.getRegions());
		mes.putProperty(alert_duration, alert.getDuration());
		mes.putProperty(alert_start, alert.getStartTime());

		this.traceMessage("MeteoOffice publishing alert on channel1 level=" + alert.getLevel() + "\n");
		this.pubOut.publish(this.receivingInURI, "channel1", mes);

		Thread.sleep(1000);
		
		// Message yellow qui doit être filtré
		MeteoAlertI alertYellow = new MeteoAlert(
				MeteoAlertI.AlterType.STORM,
				MeteoAlertI.Level.YELLOW,
				new RegionI[] {},
				Instant.now(),
				Duration.ofMinutes(30)
		);

		MessageI mesYellow = new Message(alertYellow, Instant.now());
		mesYellow.putProperty(alert_type, (Serializable) alertYellow.getAlertType());
		mesYellow.putProperty(alert_level, (Serializable) alertYellow.getLevel());

		this.traceMessage("MeteoOffice publishing YELLOW alert (must be filtered)\n");
		this.pubOut.publish(this.receivingInURI, "channel1", mesYellow);
	}

	@Override
	public synchronized void finalise() throws Exception {
		try { this.doPortDisconnection(this.regOut.getPortURI()); } catch (Exception ignore) {}
		try { this.doPortDisconnection(this.pubOut.getPortURI()); } catch (Exception ignore) {}
		super.finalise();
	}

	@Override
	public synchronized void shutdown() throws ComponentShutdownException {
		try {
			this.receivingIn.unpublishPort();
			this.regOut.unpublishPort();
			this.pubOut.unpublishPort();
		} catch (Exception e) {
			throw new ComponentShutdownException(e);
		}
		super.shutdown();
	}
}

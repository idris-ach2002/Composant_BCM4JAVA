package fr.sorbonne_u.cps.meteo.composants.meteo_station;

import java.time.Instant;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;

import fr.sorbonne_u.components.AbstractComponent;
import fr.sorbonne_u.components.AbstractPort;
import fr.sorbonne_u.components.annotations.OfferedInterfaces;
import fr.sorbonne_u.components.annotations.RequiredInterfaces;
import fr.sorbonne_u.components.exceptions.ComponentShutdownException;
import fr.sorbonne_u.components.exceptions.ComponentStartException;
import fr.sorbonne_u.cps.meteo.composants.common.ClientOutboundPort;
import fr.sorbonne_u.cps.meteo.composants.common.PrintingReceivingInboundPort;
import fr.sorbonne_u.cps.meteo.interfaces.PositionI;
import fr.sorbonne_u.cps.meteo.system.Position;
import fr.sorbonne_u.cps.meteo.system.WindData;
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
public class MeteoStation extends AbstractComponent {
	public static final int NB_THREADS = 1;
	private static AtomicInteger compteur = new AtomicInteger(0);
	
	private int getNextValue() {return compteur.incrementAndGet();};

	private final PositionI pos;

	private final PrintingReceivingInboundPort receivingIn;
	private final String receivingInURI;

	private final RegistrationOutboundPort regOut;
	private final String regOutURI;

	private final ClientOutboundPort pubOut;
	private final String pubOutURI;

	private final Random rnd = new Random();

	private static final String x_prop = "x", y_prop = "y", force_prop = "force";
	
	protected MeteoStation(int x, int y, int wx, int wy) throws Exception  {
		this(x, y);
		
		this.getTracer().setTitle(this.getClass().getSimpleName() + " <" + getNextValue()+">") ;
		this.getTracer().setRelativePosition(wx, wy);
		this.toggleTracing();
		this.traceMessage("MeteoStation init. pos=(" + x + "," + y + ") receivingInURI=" + receivingInURI + "\n");
	}

	protected MeteoStation(int x, int y) throws Exception {
		super(NB_THREADS, 0);

		this.pos = new Position(x, y);

		this.receivingInURI = AbstractPort.generatePortURI();
		this.receivingIn = new PrintingReceivingInboundPort(receivingInURI, this);
		this.receivingIn.publishPort();

		this.regOutURI = AbstractPort.generatePortURI();
		this.regOut = new RegistrationOutboundPort(regOutURI, this);
		this.regOut.publishPort();

		this.pubOutURI = AbstractPort.generatePortURI();
		this.pubOut = new ClientOutboundPort(pubOutURI, this);
		this.pubOut.publishPort();
	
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
		Thread.sleep(2000);

		String brokerPublishingURI = this.regOut.register(this.receivingInURI, RegistrationClass.FREE);
		this.traceMessage("MeteoStation registered. brokerPublishingURI=" + brokerPublishingURI + "\n");

		this.doPortConnection(
				this.pubOut.getPortURI(),
				brokerPublishingURI,
				PublishingConnector.class.getCanonicalName());
		this.traceMessage("MeteoStation connected to broker publishing port.\n");

		double x = (rnd.nextBoolean() ? 1 : -1) * (5 + rnd.nextInt(30));
		double y = (rnd.nextBoolean() ? 1 : -1) * (5 + rnd.nextInt(30));
		WindData data = new WindData(pos, x, y);

		MessageI mes = new Message(data, Instant.now());
		mes.putProperty(x_prop, data.xComponent());
		mes.putProperty(y_prop, data.yComponent());
		mes.putProperty(force_prop, data.force());

		this.traceMessage("MeteoStation publishing on channel0 force=" + data.force() + "\n");
		this.pubOut.publish(this.receivingInURI, "channel0", mes);

		Thread.sleep(1000);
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

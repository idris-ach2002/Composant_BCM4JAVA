package fr.sorbonne_u.cps.meteo.composants.meteo_station;

import java.time.Instant;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;

import fr.sorbonne_u.components.AbstractComponent;
import fr.sorbonne_u.components.AbstractPort;
import fr.sorbonne_u.components.annotations.OfferedInterfaces;
import fr.sorbonne_u.cps.meteo.composants.plugins.PublishingPlugin;
import fr.sorbonne_u.cps.meteo.composants.plugins.RegistrationPlugin;
import fr.sorbonne_u.cps.meteo.interfaces.PositionI;
import fr.sorbonne_u.cps.meteo.system.Position;
import fr.sorbonne_u.cps.meteo.system.WindData;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageI;
import fr.sorbonne_u.cps.pubsub.interfaces.ReceivingCI;
import fr.sorbonne_u.cps.pubsub.system.Message;

@OfferedInterfaces(offered = { ReceivingCI.class })
public class MeteoStation extends AbstractComponent {
	public static final int NB_THREADS = 1;
	private static AtomicInteger compteur = new AtomicInteger(0);

	private int getNextValue() {
		return compteur.incrementAndGet();
	};

	private final PositionI pos;

	private final RegistrationPlugin plgReg;

	private final PublishingPlugin plgPub;

	private final Random rnd = new Random();

	private static final String x_prop = "x", y_prop = "y", force_prop = "force";

	protected MeteoStation(int x, int y, int wx, int wy) throws Exception {
		this(x, y);

		this.getTracer().setTitle(this.getClass().getSimpleName() + " <" + getNextValue() + ">");
		this.getTracer().setRelativePosition(wx, wy);
		this.toggleTracing();
		this.traceMessage("MeteoStation init. pos=(" + x + "," + y + ") \n");
	}

	protected MeteoStation(int x, int y) throws Exception {
		super(NB_THREADS, 0);

		this.pos = new Position(x, y);

		plgReg = new RegistrationPlugin();
		plgReg.setPluginURI(AbstractPort.generatePortURI());
		this.installPlugin(plgReg);
		plgPub = new PublishingPlugin(plgReg.getRegistrationURI());
		plgPub.setPluginURI(AbstractPort.generatePortURI());
		this.installPlugin(plgPub);
	}

	@Override
	public synchronized void execute() throws Exception {
		super.execute();

		// Give subscribers time to register + subscribe.
		Thread.sleep(2000);

		double x = (rnd.nextBoolean() ? 1 : -1) * (5 + rnd.nextInt(30));
		double y = (rnd.nextBoolean() ? 1 : -1) * (5 + rnd.nextInt(30));
		WindData data = new WindData(pos, x, y);

		MessageI mes = new Message(data, Instant.now());
		mes.putProperty(x_prop, data.xComponent());
		mes.putProperty(y_prop, data.yComponent());
		mes.putProperty(force_prop, data.force());

		this.traceMessage("MeteoStation publishing on channel0 force=" + data.force() + "\n");
		plgPub.getPubOut().publish(plgReg.getRegistrationURI(), "channel0", mes);

		Thread.sleep(1000);
	}
}

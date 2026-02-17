package fr.sorbonne_u.cps.meteo.composants.eolienne;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import fr.sorbonne_u.components.AbstractComponent;
import fr.sorbonne_u.components.AbstractPort;
import fr.sorbonne_u.components.annotations.OfferedInterfaces;
import fr.sorbonne_u.components.annotations.RequiredInterfaces;
import fr.sorbonne_u.cps.meteo.composants.plugins.RegistrationPlugin;
import fr.sorbonne_u.cps.meteo.composants.plugins.client.EolienneReceivingPlugin;
import fr.sorbonne_u.cps.meteo.composants.plugins.client.ReceivingPlugin;
import fr.sorbonne_u.cps.meteo.interfaces.MeteoAlertI;
import fr.sorbonne_u.cps.meteo.interfaces.PositionI;
import fr.sorbonne_u.cps.meteo.interfaces.WindDataI;
import fr.sorbonne_u.cps.meteo.system.Position;
import fr.sorbonne_u.cps.meteo.system.WindData;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageFilterI;
import fr.sorbonne_u.cps.pubsub.interfaces.ReceivingCI;
import fr.sorbonne_u.cps.pubsub.interfaces.RegistrationCI;
import fr.sorbonne_u.cps.pubsub.interfaces.RegistrationCI.RegistrationClass;
import fr.sorbonne_u.cps.pubsub.system.MessageFilter;

@OfferedInterfaces(offered = { ReceivingCI.class })
@RequiredInterfaces(required = { RegistrationCI.class })
public class Eolienne extends AbstractComponent {
	public static final int NB_THREADS = 1;
	private static AtomicInteger compteur = new AtomicInteger(0);
	
	private int getNextValue() {return compteur.incrementAndGet();};
	
	/* On ajoute la logique des plugins côté Regestration + Receiving*/
	private ReceivingPlugin plgRecv;
	private RegistrationPlugin plgReg;
	private String plgRecvUri;
	private String plgRegUri;
	
	private final Position position;

	private static final double MAX_DISTANCE = 100.0;
	private static final long MAX_AGE_MS = 10_000;
	
	private String alert_level = "level";

	private final List<TimedWindData> buffer = new ArrayList<>();

	protected Eolienne(int x, int y) throws Exception {
		super(NB_THREADS, 0);

		this.position = new Position(x, y);
		/*
		 * 
		  Instanciation et installation des plugins
		 *
		*/
		
		//
		// *******     Registration          *********
		//
		
		plgReg = new RegistrationPlugin();
		// à changer version plugin ici on s'appui sur celui du port
		plgRegUri = AbstractPort.generatePortURI();
		plgReg.setPluginURI(plgRegUri);
		this.installPlugin(plgReg);
		assert	this.isInstalled(plgRegUri);
		assert	this.getPlugin(plgRegUri) == plgReg;
		
		
		//
		// *******     Receiving          *********
		//

		plgRecv = new EolienneReceivingPlugin();
		// à changer version plugin ici on s'appui sur celui du port
		plgRecvUri = AbstractPort.generatePortURI();
		plgRecv.setPluginURI(plgRegUri);
		this.installPlugin(plgRecv);
		assert	this.isInstalled(plgRegUri);
		assert	this.getPlugin(plgRecvUri) == plgRecv;


		// Configuration de la fenêtre
		this.getTracer().setTitle(this.getClass().getSimpleName() + " <" + getNextValue()+">") ;
		this.getTracer().setRelativePosition(3, 0);
		this.toggleTracing();
		this.traceMessage("Eolienne init. inPortURI=" + this.plgRecv.getInboundPortURI() + "\n");
	}


	@Override
	public synchronized void execute() throws Exception {
		super.execute();

		// Register first
		String brokerPubURI = this.plgReg.register(this.plgRecv.getInboundPortURI(), RegistrationClass.FREE);
		this.traceMessage("Eolienne registered. brokerPubURI=" + brokerPubURI + "\n");

		// Subscribe to channel1 to receive MeteoOffice alerts
		MessageFilter.PropertyFilter levelFilter = new MessageFilter.PropertyFilter(
				alert_level,
				new MessageFilter.EqualsValueFilter(MeteoAlertI.Level.ORANGE));

		MessageFilter filter = new MessageFilter(
				new MessageFilter.PropertyFilterI[] { levelFilter },
				null,
				null);

		this.plgReg.subscribe(this.plgRecv.getInboundPortURI(), "channel1", filter);
		this.plgReg.subscribe(this.plgRecv.getInboundPortURI(), "channel0", (MessageFilterI) null);
		this.traceMessage("Eolienne subscribed to channel1 (filter: level == ORANGE).\n");

		// Wait so we can actually receive and print
		Thread.sleep(6000);
	}
	
	
	/*
	 *  **************************************************************************************
	 * Data process pipeline
	 *  **************************************************************************************
	 */


	private static class TimedWindData {
		WindDataI data;
		long timestamp;

		TimedWindData(WindDataI d, long t) {
			this.data = d;
			this.timestamp = t;
		}
	}

	public synchronized void acceptWindData(WindDataI d) {
		buffer.add(new TimedWindData(d, System.currentTimeMillis()));
		cleanOldData();
		this.traceMessage("Eolienne buffered WindData. bufferSize=" + buffer.size() + "\n");
	}

	private void cleanOldData() {
		long now = System.currentTimeMillis();
		Iterator<TimedWindData> it = buffer.iterator();
		while (it.hasNext()) {
			TimedWindData t = it.next();
			if (now - t.timestamp > MAX_AGE_MS)
				it.remove();
		}
	}

	public synchronized WindDataI computeResultingWind() {
		double sumX = 0.0;
		double sumY = 0.0;

		for (TimedWindData t : buffer) {
			PositionI stationPos = t.data.getPosition();
			if (!(stationPos instanceof Position))
				continue;
			Position p = (Position) stationPos;

			double dist = distance(p.getX(), p.getY(), position.getX(), position.getY());
			if (dist > MAX_DISTANCE || dist == 0)
				continue;

			double weight = 1.0 / dist;
			sumX += weight * t.data.xComponent();
			sumY += weight * t.data.yComponent();
		}

		double resX = -sumX;
		double resY = -sumY;
		WindData result = new WindData(position, resX, resY);

		this.traceMessage("Eolienne computed wind: force=" + result.force() + "\n");
		return result;
	}

	private double distance(int x1, int y1, int x2, int y2) {
		return Math.sqrt(Math.pow(x1 - x2, 2) + Math.pow(y1 - y2, 2));
	}
}

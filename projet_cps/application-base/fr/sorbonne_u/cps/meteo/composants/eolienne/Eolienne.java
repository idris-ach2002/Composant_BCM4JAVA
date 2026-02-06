package fr.sorbonne_u.cps.meteo.composants.eolienne;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;

import fr.sorbonne_u.components.AbstractComponent;
import fr.sorbonne_u.components.annotations.OfferedInterfaces;
import fr.sorbonne_u.components.exceptions.ComponentShutdownException;
import fr.sorbonne_u.cps.meteo.interfaces.PositionI;
import fr.sorbonne_u.cps.meteo.interfaces.WindDataI;
import fr.sorbonne_u.cps.meteo.system.Position;
import fr.sorbonne_u.cps.meteo.system.WindData;

@OfferedInterfaces(offered = {
	    EolienneCI.class
	})
public class Eolienne extends AbstractComponent {
	public static final String EOLIENNE_IN_URI = "eolienne-in-port-uri";
	public static final int NB_THREADS = 1;
	protected final EolienneInboundPort inPort;
	private final Position position;

	private static final double MAX_DISTANCE = 100.0; // Distance max de la pertinence des données
	private static final long MAX_AGE_MS = 10_000; // Temps avant sup des anciennes données

	private final List<TimedWindData> buffer = new ArrayList<>();

	protected Eolienne(int x, int y) throws Exception {
		super(NB_THREADS, 0);
		this.position = new Position(x, y);

		this.inPort = new EolienneInboundPort(EOLIENNE_IN_URI, this);
		this.inPort.publishPort();
		this.toggleTracing();
        this.traceMessage("Eolienne initialisé\n");
	}
	
	@Override
	public synchronized void finalise() throws Exception {
		this.doPortDisconnection(EOLIENNE_IN_URI);
		super.finalise();
	}
	
	@Override
	public synchronized void shutdown() throws ComponentShutdownException {
		try {
			this.inPort.unpublishPort();
		} catch (Exception e) {
			throw new ComponentShutdownException(e);
		}
		super.shutdown();
	}

	private static class TimedWindData {
		WindDataI data;
		long timestamp;

		TimedWindData(WindDataI d, long t) {
			this.data = d;
			this.timestamp = t;
		}
	}

	protected synchronized void acceptWindData(WindDataI d) {
		buffer.add(new TimedWindData(d, System.currentTimeMillis()));
		cleanOldData();
	}

	private void cleanOldData() {
		long now = System.currentTimeMillis();
		Iterator<TimedWindData> it = buffer.iterator();
		while (it.hasNext()) {
			TimedWindData t = it.next();
			if (now - t.timestamp > MAX_AGE_MS) {
				it.remove();
			}
		}
	}

	protected synchronized WindDataI computeResultingWind() {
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

		return new WindData(position, resX, resY);
	}

	private double distance(int x1, int y1, int x2, int y2) {
		return Math.sqrt(Math.pow(x1 - x2, 2) + Math.pow(y1 - y2, 2));
	}
}
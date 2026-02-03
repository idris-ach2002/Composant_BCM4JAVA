package fr.sorbonne_u.cps.meteo.composants.meteo_station;

import java.time.Instant;

import fr.sorbonne_u.components.AbstractComponent;
import fr.sorbonne_u.components.annotations.RequiredInterfaces;
import fr.sorbonne_u.components.exceptions.ComponentShutdownException;
import fr.sorbonne_u.cps.meteo.interfaces.PositionI;
import fr.sorbonne_u.cps.meteo.interfaces.WindDataI;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageI;
import fr.sorbonne_u.cps.pubsub.system.Message;

@RequiredInterfaces(required = { MeteoStationCI.class })
public class MeteoStation extends AbstractComponent {
	public static final String METEO_STATION_OP_URI = "meteo-station-op-uri";
	protected MeteoStationOutboundPort outPort;

	public MeteoStation(int nbThreads, int nbSchedulableThreads) throws Exception {
		super(1, 0);
		this.outPort = new MeteoStationOutboundPort(METEO_STATION_OP_URI, this);
		this.outPort.publishPort();
		this.toggleLogging();
		this.toggleTracing();
	}

	private PositionI pos;
	private WindDataI data;
	private static final String x_prop = "x",  y_prop =  "y", force_prop = "force";

	@Override
	public synchronized void finalise() throws Exception {
		this.doPortDisconnection(METEO_STATION_OP_URI);
		super.finalise();
	}
	
	@Override 
	public synchronized void execute() throws Exception {
		super.execute();
		// Prépare le message
		MessageI mes = new Message(data, Instant.now());
		mes.putProperty(x_prop, data.xComponent());
		mes.putProperty(y_prop, data.yComponent());
		mes.putProperty(force_prop, data.force());
		this.outPort.sendData(mes);
		// à travailler sur la logique de la siuscription avant l'envoi
	}

	@Override
	public synchronized void shutdown() throws ComponentShutdownException {
		try {
			this.outPort.unpublishPort();
		} catch (Exception e) {
			throw new ComponentShutdownException(e);
		}
		super.shutdown();
	}

	public void receiveData(WindDataI data) {
		if (this.data == null) {
			this.data = data;
		}
	}

}
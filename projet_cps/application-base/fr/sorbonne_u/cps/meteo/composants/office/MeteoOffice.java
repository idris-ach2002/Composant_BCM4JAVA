package fr.sorbonne_u.cps.meteo.composants.office;

import java.io.Serializable;
import java.time.Duration;
import java.time.Instant;

import fr.sorbonne_u.components.AbstractComponent;
import fr.sorbonne_u.components.annotations.RequiredInterfaces;
import fr.sorbonne_u.components.exceptions.ComponentShutdownException;
import fr.sorbonne_u.cps.meteo.interfaces.MeteoAlertI;
import fr.sorbonne_u.cps.meteo.interfaces.RegionI;
import fr.sorbonne_u.cps.meteo.interfaces.MeteoAlertI.AlertTypeI;
import fr.sorbonne_u.cps.meteo.interfaces.MeteoAlertI.LevelI;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageI;
import fr.sorbonne_u.cps.pubsub.system.Message;

@RequiredInterfaces(required = { MeteoOfficeCI.class })
public class MeteoOffice extends AbstractComponent {
public static final String METEO_OFFICE_OP_URI = "meteo-office-op-uri";
	protected MeteoOfficeOutboundPort outPort;

	public MeteoOffice(int nbThreads, int nbSchedulableThreads) throws Exception {
		super(1, 0);
		this.outPort = new MeteoOfficeOutboundPort(METEO_OFFICE_OP_URI, this);
		this.outPort.publishPort();
		this.toggleLogging();
		this.toggleTracing();
	}

	private MeteoAlertI alert;
	
	private static final String 
			alert_type = "alert",
			alert_level =  "level",
			alert_concerned_regions = "regions",
			alert_duration = "duration",
			alert_start = "startTime";

	@Override
	public synchronized void finalise() throws Exception {
		this.doPortDisconnection(METEO_OFFICE_OP_URI);
		super.finalise();
	}
	
	@Override 
	public synchronized void execute() throws Exception {
		super.execute();
		// emboite l'alerte dans un message sérialisé
		MessageI mes = new Message(alert, Instant.now());
		mes.putProperty(alert_type, (Serializable)alert.getAlertType());
		mes.putProperty(alert_level, (Serializable)alert.getLevel());
		mes.putProperty(alert_concerned_regions, alert.getRegions());
		mes.putProperty(alert_duration, alert.getDuration());
		mes.putProperty(alert_start, alert.getStartTime());
		this.outPort.alert(mes);
		// à travailler sur la logique de la souscription avant l'envoi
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
}

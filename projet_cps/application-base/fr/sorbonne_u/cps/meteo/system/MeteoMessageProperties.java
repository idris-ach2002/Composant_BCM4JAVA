package fr.sorbonne_u.cps.meteo.system;

import java.io.Serializable;
import java.time.Instant;
import java.util.Hashtable;

import fr.sorbonne_u.cps.meteo.interfaces.MeteoAlertI;
import fr.sorbonne_u.cps.meteo.interfaces.WindDataI;

/**
 * Single point of definition for application message properties.
 *
 * Property names remain strings because the public MessageI API uses names as
 * strings. Values are deliberately typed: MeteoMessageKind, StationIdentifier,
 * OfficeIdentifier, MeteoRegion, Double, MeteoAlertI.Level and
 * MeteoAlertI.AlertType.
 */
public final class MeteoMessageProperties {
	public static final String KIND = "kind";
	public static final String STATION_ID = "stationId";
	public static final String OFFICE_ID = "officeId";
	public static final String REGION = "region";
	public static final String WIND_SPEED = "windSpeed";
	public static final String DIRECTION_DEG = "directionDeg";
	public static final String GUST = "gust";
	public static final String LEVEL = "level";
	public static final String ALERT_TYPE = "alertType";
	public static final String OBSERVED_AT = "observedAt";

	private MeteoMessageProperties() {
	}

	public static Hashtable<String, Serializable> windObservationProperties(
			StationIdentifier stationId,
			MeteoRegion region,
			WindDataI wind,
			double directionDeg,
			double gust,
			Instant observedAt) {
		if (stationId == null || region == null || wind == null || observedAt == null) {
			throw new IllegalArgumentException("wind message properties must be fully defined");
		}
		Hashtable<String, Serializable> props = new Hashtable<String, Serializable>();
		props.put(KIND, MeteoMessageKind.WIND_OBSERVATION);
		props.put(STATION_ID, stationId);
		props.put(REGION, region);
		props.put(WIND_SPEED, Double.valueOf(wind.force()));
		props.put(DIRECTION_DEG, Double.valueOf(directionDeg));
		props.put(GUST, Double.valueOf(gust));
		props.put(OBSERVED_AT, observedAt);
		return props;
	}

	public static Hashtable<String, Serializable> alertProperties(
			OfficeIdentifier officeId,
			MeteoRegion region,
			MeteoAlertI.AlertType type,
			MeteoAlertI.Level level) {
		if (officeId == null || region == null || type == null || level == null) {
			throw new IllegalArgumentException("alert message properties must be fully defined");
		}
		Hashtable<String, Serializable> props = new Hashtable<String, Serializable>();
		props.put(KIND, MeteoMessageKind.METEO_ALERT);
		props.put(OFFICE_ID, officeId);
		props.put(REGION, region);
		props.put(ALERT_TYPE, type);
		props.put(LEVEL, level);
		return props;
	}
}

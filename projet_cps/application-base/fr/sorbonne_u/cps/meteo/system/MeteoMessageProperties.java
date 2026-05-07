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
	/**
	 * Attribute storing the kind associated with this instance.
	 */
	public static final String KIND = "kind";
	/**
	 * Attribute storing the station id associated with this instance.
	 */
	public static final String STATION_ID = "stationId";
	/**
	 * Attribute storing the office id associated with this instance.
	 */
	public static final String OFFICE_ID = "officeId";
	/**
	 * Attribute storing the region associated with this instance.
	 */
	public static final String REGION = "region";
	/**
	 * Attribute storing the wind speed associated with this instance.
	 */
	public static final String WIND_SPEED = "windSpeed";
	/**
	 * Attribute storing the direction deg associated with this instance.
	 */
	public static final String DIRECTION_DEG = "directionDeg";
	/**
	 * Attribute storing the gust associated with this instance.
	 */
	public static final String GUST = "gust";
	/**
	 * Attribute storing the level associated with this instance.
	 */
	public static final String LEVEL = "level";
	/**
	 * Attribute storing the alert type associated with this instance.
	 */
	public static final String ALERT_TYPE = "alertType";
	/**
	 * Attribute storing the observed at associated with this instance.
	 */
	public static final String OBSERVED_AT = "observedAt";

	/**
	 * Create an instance of <code>MeteoMessageProperties</code>.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 */
	private MeteoMessageProperties() {
	}

	/**
	 * Return the wind observation properties value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param stationId	the station id used by this operation.
	 * @param region	the region used by this operation.
	 * @param wind	the wind used by this operation.
	 * @param directionDeg	the direction deg used by this operation.
	 * @param gust	the gust used by this operation.
	 * @param observedAt	the observed at used by this operation.
	 * @return	the result produced by this operation.
	 */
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

	/**
	 * Return the alert properties value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param officeId	the office id used by this operation.
	 * @param region	the region used by this operation.
	 * @param type	the type used by this operation.
	 * @param level	the level used by this operation.
	 * @return	the result produced by this operation.
	 */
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

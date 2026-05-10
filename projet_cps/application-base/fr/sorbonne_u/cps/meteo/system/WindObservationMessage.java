package fr.sorbonne_u.cps.meteo.system;

import java.time.Instant;

import fr.sorbonne_u.cps.meteo.interfaces.PositionI;
import fr.sorbonne_u.cps.meteo.interfaces.WindDataI;
import fr.sorbonne_u.cps.pubsub.system.Message;

/** Message dedicated to a wind observation emitted by a meteo station. */
public class WindObservationMessage extends Message {
	/**
	 * Serialization identifier used to preserve binary compatibility.
	 */
	private static final long serialVersionUID = 1L;

	/**
	 * Identifier of the station that produced the observation.
	 */
	private final StationIdentifier stationId;
	/**
	 * Meteo region used as routing metadata.
	 */
	private final MeteoRegion region;
	/**
	 * Wind direction expressed in degrees.
	 */
	private final double directionDeg;
	/**
	 * Gust speed measured during the observation.
	 */
	private final double gust;

	/**
	 * Create an instance of <code>WindObservationMessage</code>.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code stationId != null}
	 * pre	{@code region != null}
	 * pre	{@code stationPosition != null}
	 * pre	{@code sample != null}
	 * pre	{@code timestamp != null}
	 * post	{@code getClass() == WindObservationMessage.class}
	 * </pre>
	 *
	 * @param stationId	the station id used by this operation.
	 * @param region	the region used by this operation.
	 * @param stationPosition	the station position used by this operation.
	 * @param sample	the sample used by this operation.
	 * @param timestamp	the timestamp used by this operation.
	 */
	public WindObservationMessage(
			StationIdentifier stationId,
			MeteoRegion region,
			PositionI stationPosition,
			WindObservationSample sample,
			Instant timestamp) {
		this(stationId, region, sample.toWindData(stationPosition), sample.directionDeg(), sample.gust(), timestamp);
	}

	/**
	 * Create an instance of <code>WindObservationMessage</code>.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code stationId != null}
	 * pre	{@code region != null}
	 * pre	{@code data != null}
	 * pre	{@code !Double.isNaN(directionDeg)}
	 * pre	{@code !Double.isNaN(gust) && gust >= 0.0}
	 * pre	{@code timestamp != null}
	 * post	{@code this.stationId == stationId}
	 * post	{@code this.region == region}
	 * post	{@code this.directionDeg == directionDeg}
	 * post	{@code this.gust == gust}
	 * </pre>
	 *
	 * @param stationId	the station id used by this operation.
	 * @param region	the region used by this operation.
	 * @param data	the data used by this operation.
	 * @param directionDeg	the direction deg used by this operation.
	 * @param gust	the gust used by this operation.
	 * @param timestamp	the timestamp used by this operation.
	 */
	public WindObservationMessage(
			StationIdentifier stationId,
			MeteoRegion region,
			WindDataI data,
			double directionDeg,
			double gust,
			Instant timestamp) {
		super((java.io.Serializable) data,
				MeteoMessageProperties.windObservationProperties(stationId, region, data, directionDeg, gust, timestamp),
				timestamp);
		this.stationId = stationId;
		this.region = region;
		this.directionDeg = directionDeg;
		this.gust = gust;
	}

	/**
	 * Return the station id value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code return == this.stationId}
	 * </pre>
	 *
	 * @return	the result produced by this operation.
	 */
	public StationIdentifier stationId() {
		return this.stationId;
	}

	/**
	 * Return the region value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code return == this.region}
	 * </pre>
	 *
	 * @return	the result produced by this operation.
	 */
	public MeteoRegion region() {
		return this.region;
	}

	/**
	 * Return the direction deg value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code return == this.directionDeg}
	 * </pre>
	 *
	 * @return	the result produced by this operation.
	 */
	public double directionDeg() {
		return this.directionDeg;
	}

	/**
	 * Return the gust value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code return == this.gust}
	 * </pre>
	 *
	 * @return	the result produced by this operation.
	 */
	public double gust() {
		return this.gust;
	}

	/**
	 * Implementation of the inherited <code>getPayload</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code return == (WindDataI) super.getPayload()}
	 * </pre>
	 *
	 * @return	the result produced by this operation.
	 */
	@Override
	public WindDataI getPayload() {
		return (WindDataI) super.getPayload();
	}
}

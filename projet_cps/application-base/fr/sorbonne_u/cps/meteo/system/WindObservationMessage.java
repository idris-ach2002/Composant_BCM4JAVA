package fr.sorbonne_u.cps.meteo.system;

import java.time.Instant;

import fr.sorbonne_u.cps.meteo.interfaces.PositionI;
import fr.sorbonne_u.cps.meteo.interfaces.WindDataI;
import fr.sorbonne_u.cps.pubsub.system.Message;

/** Message dedicated to a wind observation emitted by a meteo station. */
public class WindObservationMessage extends Message {
	private static final long serialVersionUID = 1L;

	private final StationIdentifier stationId;
	private final MeteoRegion region;
	private final double directionDeg;
	private final double gust;

	public WindObservationMessage(
			StationIdentifier stationId,
			MeteoRegion region,
			PositionI stationPosition,
			WindObservationSample sample,
			Instant timestamp) {
		this(stationId, region, sample.toWindData(stationPosition), sample.directionDeg(), sample.gust(), timestamp);
	}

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

	public StationIdentifier stationId() {
		return this.stationId;
	}

	public MeteoRegion region() {
		return this.region;
	}

	public double directionDeg() {
		return this.directionDeg;
	}

	public double gust() {
		return this.gust;
	}

	@Override
	public WindDataI getPayload() {
		return (WindDataI) super.getPayload();
	}
}

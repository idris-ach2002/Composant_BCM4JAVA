package fr.sorbonne_u.cps.meteo.system;

import java.time.Duration;
import java.time.Instant;

import fr.sorbonne_u.cps.meteo.interfaces.MeteoAlertI;
import fr.sorbonne_u.cps.meteo.interfaces.RegionI;
import fr.sorbonne_u.cps.pubsub.system.Message;

/** Message dedicated to an alert emitted by a weather office. */
public class MeteoAlertMessage extends Message {
	private static final long serialVersionUID = 1L;

	private final OfficeIdentifier officeId;
	private final MeteoRegion region;

	public MeteoAlertMessage(
			OfficeIdentifier officeId,
			MeteoRegion region,
			MeteoAlertI.AlertType type,
			MeteoAlertI.Level level,
			long durationMinutes,
			Instant timestamp) {
		this(officeId, region, type, level, Duration.ofMinutes(durationMinutes), timestamp);
	}

	public MeteoAlertMessage(
			OfficeIdentifier officeId,
			MeteoRegion region,
			MeteoAlertI.AlertType type,
			MeteoAlertI.Level level,
			Duration duration,
			Instant timestamp) {
		this(officeId,
				region,
				new MeteoAlert(type, level, new RegionI[] { region.toGeometricRegion() }, timestamp, duration),
				type,
				level,
				timestamp);
	}

	private MeteoAlertMessage(
			OfficeIdentifier officeId,
			MeteoRegion region,
			MeteoAlertI alert,
			MeteoAlertI.AlertType type,
			MeteoAlertI.Level level,
			Instant timestamp) {
		super((java.io.Serializable) alert,
				MeteoMessageProperties.alertProperties(officeId, region, type, level),
				timestamp);
		this.officeId = officeId;
		this.region = region;
	}

	public OfficeIdentifier officeId() {
		return this.officeId;
	}

	public MeteoRegion region() {
		return this.region;
	}

	@Override
	public MeteoAlertI getPayload() {
		return (MeteoAlertI) super.getPayload();
	}
}

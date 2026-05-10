package fr.sorbonne_u.cps.meteo.system;

import java.time.Duration;
import java.time.Instant;

import fr.sorbonne_u.cps.meteo.interfaces.MeteoAlertI;
import fr.sorbonne_u.cps.meteo.interfaces.RegionI;
import fr.sorbonne_u.cps.pubsub.system.Message;

/** Message dedicated to an alert emitted by a weather office. */
public class MeteoAlertMessage extends Message {
	/**
	 * Serialization identifier used to preserve binary compatibility.
	 */
	private static final long serialVersionUID = 1L;

	/**
	 * Identifier of the office that issued the alert message.
	 */
	private final OfficeIdentifier officeId;
	/**
	 * Meteo region used as routing metadata.
	 */
	private final MeteoRegion region;

	/**
	 * Create an instance of <code>MeteoAlertMessage</code>.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code officeId != null}
	 * pre	{@code region != null}
	 * pre	{@code level != null}
	 * pre	{@code timestamp != null}
	 * post	{@code getClass() == MeteoAlertMessage.class}
	 * </pre>
	 *
	 * @param officeId	the office id used by this operation.
	 * @param region	the region used by this operation.
	 * @param type	the type used by this operation.
	 * @param level	the level used by this operation.
	 * @param durationMinutes	the duration minutes used by this operation.
	 * @param timestamp	the timestamp used by this operation.
	 */
	public MeteoAlertMessage(
			OfficeIdentifier officeId,
			MeteoRegion region,
			MeteoAlertI.AlertType type,
			MeteoAlertI.Level level,
			long durationMinutes,
			Instant timestamp) {
		this(officeId, region, type, level, Duration.ofMinutes(durationMinutes), timestamp);
	}

	/**
	 * Create an instance of <code>MeteoAlertMessage</code>.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code officeId != null}
	 * pre	{@code region != null}
	 * pre	{@code level != null}
	 * pre	{@code duration != null}
	 * pre	{@code timestamp != null}
	 * post	{@code getClass() == MeteoAlertMessage.class}
	 * </pre>
	 *
	 * @param officeId	the office id used by this operation.
	 * @param region	the region used by this operation.
	 * @param type	the type used by this operation.
	 * @param level	the level used by this operation.
	 * @param duration	the duration used by this operation.
	 * @param timestamp	the timestamp used by this operation.
	 */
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

	/**
	 * Create an instance of <code>MeteoAlertMessage</code>.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code officeId != null}
	 * pre	{@code region != null}
	 * pre	{@code alert != null}
	 * pre	{@code level != null}
	 * pre	{@code timestamp != null}
	 * post	{@code this.officeId == officeId}
	 * post	{@code this.region == region}
	 * </pre>
	 *
	 * @param officeId	the office id used by this operation.
	 * @param region	the region used by this operation.
	 * @param alert	the alert used by this operation.
	 * @param type	the type used by this operation.
	 * @param level	the level used by this operation.
	 * @param timestamp	the timestamp used by this operation.
	 */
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

	/**
	 * Return the office id value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code return == this.officeId}
	 * </pre>
	 *
	 * @return	the result produced by this operation.
	 */
	public OfficeIdentifier officeId() {
		return this.officeId;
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
	 * Implementation of the inherited <code>getPayload</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code return == (MeteoAlertI) super.getPayload()}
	 * </pre>
	 *
	 * @return	the result produced by this operation.
	 */
	@Override
	public MeteoAlertI getPayload() {
		return (MeteoAlertI) super.getPayload();
	}
}

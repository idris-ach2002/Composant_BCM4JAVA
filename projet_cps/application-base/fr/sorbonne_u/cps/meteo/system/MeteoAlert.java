package fr.sorbonne_u.cps.meteo.system;

import java.time.Duration;
import java.time.Instant;

import fr.sorbonne_u.cps.meteo.interfaces.MeteoAlertI;
import fr.sorbonne_u.cps.meteo.interfaces.RegionI;

/** Immutable weather alert payload. */
public class MeteoAlert implements MeteoAlertI {
	/**
	 * Serialization identifier used to preserve binary compatibility.
	 */
	private static final long serialVersionUID = 1L;

	/**
	 * Meteorological phenomenon described by the alert.
	 */
	private final AlertTypeI alertType;
	/**
	 * Severity level used by consumers to select their reaction.
	 */
	private final LevelI level;
	/**
	 * Geographical regions affected by the alert.
	 */
	private final RegionI[] regions;
	/**
	 * Instant from which the alert is active.
	 */
	private final Instant startTime;
	/**
	 * Validity period of the alert after its start instant.
	 */
	private final Duration duration;

	/**
	 * Create an instance of <code>MeteoAlert</code>.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code alertType != null}
	 * pre	{@code level != null}
	 * pre	{@code regions != null}
	 * pre	{@code java.util.stream.Stream.of(regions).allMatch(e -> e != null)}
	 * pre	{@code startTime != null}
	 * pre	{@code duration != null}
	 * post	{@code this.alertType == alertType}
	 * post	{@code this.level == level}
	 * post	{@code this.startTime == startTime}
	 * post	{@code this.duration == duration}
	 * </pre>
	 *
	 * @param alertType	the alert type used by this operation.
	 * @param level	the level used by this operation.
	 * @param regions	the regions used by this operation.
	 * @param startTime	the start time used by this operation.
	 * @param duration	the duration used by this operation.
	 */
	public MeteoAlert(AlertTypeI alertType, LevelI level, RegionI[] regions, Instant startTime, Duration duration) {
		if (alertType == null || level == null || regions == null || regions.length == 0
				|| startTime == null || duration == null) {
			throw new IllegalArgumentException("alertType, level, regions, startTime and duration must be defined");
		}
		this.alertType = alertType;
		this.level = level;
		this.regions = regions.clone();
		this.startTime = startTime;
		this.duration = duration;
	}

	/**
	 * Implementation of the inherited <code>getAlertType</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code return == alertType}
	 * </pre>
	 *
	 * @return	the result produced by this operation.
	 */
	@Override
	public AlertTypeI getAlertType() {
		return alertType;
	}

	/**
	 * Implementation of the inherited <code>getLevel</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code return == level}
	 * </pre>
	 *
	 * @return	the result produced by this operation.
	 */
	@Override
	public LevelI getLevel() {
		return level;
	}

	/**
	 * Implementation of the inherited <code>getRegions</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code return == regions.clone()}
	 * </pre>
	 *
	 * @return	the result produced by this operation.
	 */
	@Override
	public RegionI[] getRegions() {
		return regions.clone();
	}

	/**
	 * Implementation of the inherited <code>getStartTime</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code return == startTime}
	 * </pre>
	 *
	 * @return	the result produced by this operation.
	 */
	@Override
	public Instant getStartTime() {
		return startTime;
	}

	/**
	 * Implementation of the inherited <code>getDuration</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code return == duration}
	 * </pre>
	 *
	 * @return	the result produced by this operation.
	 */
	@Override
	public Duration getDuration() {
		return duration;
	}

	/**
	 * Implementation of the inherited <code>toString</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code return == "MeteoAlert(type=" + alertType + ", level=" + level + ", start=" + startTime + ", duration=" + duration + ")"}
	 * </pre>
	 *
	 * @return	the result produced by this operation.
	 */
	@Override
	public String toString() {
		return "MeteoAlert(type=" + alertType + ", level=" + level
				+ ", start=" + startTime + ", duration=" + duration + ")";
	}
}

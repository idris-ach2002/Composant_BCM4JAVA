package fr.sorbonne_u.cps.meteo.system;

import java.time.Duration;
import java.time.Instant;

import fr.sorbonne_u.cps.meteo.interfaces.MeteoAlertI;
import fr.sorbonne_u.cps.meteo.interfaces.RegionI;

/** Immutable weather alert payload. */
public class MeteoAlert implements MeteoAlertI {
	/**
	 * Attribute storing the serial version uid associated with this instance.
	 */
	private static final long serialVersionUID = 1L;

	/**
	 * Attribute storing the alert type associated with this instance.
	 */
	private final AlertTypeI alertType;
	/**
	 * Attribute storing the level associated with this instance.
	 */
	private final LevelI level;
	/**
	 * Attribute storing the regions associated with this instance.
	 */
	private final RegionI[] regions;
	/**
	 * Attribute storing the start time associated with this instance.
	 */
	private final Instant startTime;
	/**
	 * Attribute storing the duration associated with this instance.
	 */
	private final Duration duration;

	/**
	 * Create an instance of <code>MeteoAlert</code>.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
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
	 * post	{@code true}	// no postcondition.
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
	 * post	{@code true}	// no postcondition.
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
	 * post	{@code true}	// no postcondition.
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
	 * post	{@code true}	// no postcondition.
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
	 * post	{@code true}	// no postcondition.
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
	 * post	{@code true}	// no postcondition.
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

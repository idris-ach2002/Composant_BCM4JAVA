package fr.sorbonne_u.cps.meteo.system;

import java.time.Duration;
import java.time.Instant;

import fr.sorbonne_u.cps.meteo.interfaces.MeteoAlertI;
import fr.sorbonne_u.cps.meteo.interfaces.RegionI;

/** Immutable weather alert payload. */
public class MeteoAlert implements MeteoAlertI {
	private static final long serialVersionUID = 1L;

	private final AlertTypeI alertType;
	private final LevelI level;
	private final RegionI[] regions;
	private final Instant startTime;
	private final Duration duration;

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

	@Override
	public AlertTypeI getAlertType() {
		return alertType;
	}

	@Override
	public LevelI getLevel() {
		return level;
	}

	@Override
	public RegionI[] getRegions() {
		return regions.clone();
	}

	@Override
	public Instant getStartTime() {
		return startTime;
	}

	@Override
	public Duration getDuration() {
		return duration;
	}

	@Override
	public String toString() {
		return "MeteoAlert(type=" + alertType + ", level=" + level
				+ ", start=" + startTime + ", duration=" + duration + ")";
	}
}

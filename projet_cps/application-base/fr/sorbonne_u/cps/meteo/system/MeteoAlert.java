package fr.sorbonne_u.cps.meteo.system;

import java.time.Duration;
import java.time.Instant;

import fr.sorbonne_u.cps.meteo.interfaces.MeteoAlertI;
import fr.sorbonne_u.cps.meteo.interfaces.RegionI;

public class MeteoAlert implements MeteoAlertI {
	private static final long serialVersionUID = 1L;
	private AlertTypeI alert;
	private LevelI level;
	private RegionI[] regions;
	private Instant startTime;
	private Duration duration;

	public MeteoAlert(AlertTypeI alert, LevelI level, RegionI[] regions, Instant startTime, Duration duration) {
		this.alert = alert;
		this.level = level;
		this.regions = regions;
		this.startTime = startTime;
		this.duration = duration;
	}
	

	@Override
	public AlertTypeI getAlertType() {
		return alert;
	}

	@Override
	public LevelI getLevel() {
		return level;
	}

	@Override
	public RegionI[] getRegions() {
		return regions;
	}

	@Override
	public Instant getStartTime() {
		return startTime;
	}

	@Override
	public Duration getDuration() {
		return duration;
	}

}

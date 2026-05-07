package fr.sorbonne_u.cps.meteo.system;

import java.io.Serializable;

/**
 * Typed discriminator for application messages exchanged by the meteo scenario.
 *
 * The pub/sub framework still names properties with strings because MessageI
 * requires it, but the values carried by those properties are application types,
 * not encoded strings.
 */
public enum MeteoMessageKind implements Serializable {
	/** Enumeration value representing wind observation. */
	WIND_OBSERVATION,
	/** Enumeration value representing meteo alert. */
	METEO_ALERT
}

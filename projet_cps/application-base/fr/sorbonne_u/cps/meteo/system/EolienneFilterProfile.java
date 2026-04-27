package fr.sorbonne_u.cps.meteo.system;

import java.io.Serializable;

/** Filter profile used by an eolienne in the integration scenario. */
public enum EolienneFilterProfile implements Serializable {
	NORTH_OPERATIONAL,
	SOUTH_CROSSWIND,
	COAST_GUST,
	NORTH_EXTREME;

	public static EolienneFilterProfile fromLegacyIndex(int index) {
		switch (index) {
		case 0:
			return NORTH_OPERATIONAL;
		case 1:
			return SOUTH_CROSSWIND;
		case 2:
			return COAST_GUST;
		case 3:
		default:
			return NORTH_EXTREME;
		}
	}
}

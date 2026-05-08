package fr.sorbonne_u.cps.meteo.system;

import java.io.Serializable;

/** Filter profile used by an eolienne in the integration scenario. */
public enum EolienneFilterProfile implements Serializable {
	/** Enumeration value representing north operational. */
	NORTH_OPERATIONAL,
	/** Enumeration value representing south crosswind. */
	SOUTH_CROSSWIND,
	/** Enumeration value representing coast gust. */
	COAST_GUST,
	NORTH_EXTREME;

	/**
	 * Return the from legacy index value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param index	the index used by this operation.
	 * @return	the result produced by this operation.
	 */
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

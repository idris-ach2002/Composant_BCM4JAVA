package fr.sorbonne_u.cps.meteo.system;

import java.io.Serializable;

import fr.sorbonne_u.cps.meteo.interfaces.RegionI;

/**
 * Operational regions used by the test scenario.
 *
 * Each value is both a typed property value and a factory for the concrete
 * geometric area used in alert payloads.
 */
public enum MeteoRegion implements Serializable {
	/** Enumeration value representing north. */
	NORTH,
	/** Enumeration value representing south. */
	SOUTH,
	/** Enumeration value representing coast. */
	COAST,
	GENERIC;

	/**
	 * Return the from string value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param value	the value used by this operation.
	 * @return	the result produced by this operation.
	 */
	public static MeteoRegion fromString(String value) {
		if (value == null || value.trim().isEmpty()) {
			return GENERIC;
		}
		return MeteoRegion.valueOf(value.trim().toUpperCase());
	}

	/**
	 * Return the to geometric region value computed by this operation.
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
	public RegionI toGeometricRegion() {
		switch (this) {
		case NORTH:
			return Region.rectangle(0.0, 500.0, 500.0, 1000.0);
		case SOUTH:
			return Region.rectangle(500.0, 0.0, 1000.0, 500.0);
		case COAST:
			return Region.rectangle(0.0, 0.0, 500.0, 500.0);
		case GENERIC:
		default:
			return Region.rectangle(0.0, 0.0, 1000.0, 1000.0);
		}
	}
}

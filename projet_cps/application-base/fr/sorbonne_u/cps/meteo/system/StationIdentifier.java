package fr.sorbonne_u.cps.meteo.system;

import java.io.Serializable;

/** Immutable identifier for a meteo station. */
public final class StationIdentifier implements Serializable, Comparable<StationIdentifier> {
	/**
	 * Serialization identifier used to preserve binary compatibility.
	 */
	private static final long serialVersionUID = 1L;

	/**
	 * Canonical textual identifier stored in messages and traces.
	 */
	private final String value;

	/**
	 * Create an instance of <code>StationIdentifier</code>.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code value != null && !value.isEmpty()}
	 * post	{@code getClass() == StationIdentifier.class}
	 * </pre>
	 *
	 * @param value	the value used by this operation.
	 */
	public StationIdentifier(String value) {
		if (value == null || value.trim().isEmpty()) {
			throw new IllegalArgumentException("station identifier must be non empty");
		}
		this.value = value.trim();
	}

	/**
	 * Return the of value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code value != null && !value.isEmpty()}
	 * post	{@code return == new StationIdentifier(value)}
	 * </pre>
	 *
	 * @param value	the value used by this operation.
	 * @return	the result produced by this operation.
	 */
	public static StationIdentifier of(String value) {
		return new StationIdentifier(value);
	}

	/**
	 * Return the value value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code return == this.value}
	 * </pre>
	 *
	 * @return	the result produced by this operation.
	 */
	public String value() {
		return this.value;
	}

	/**
	 * Implementation of the inherited <code>compareTo</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code other != null}
	 * post	{@code return == this.value.compareTo(other.value)}
	 * </pre>
	 *
	 * @param other	the other used by this operation.
	 * @return	the result produced by this operation.
	 */
	@Override
	public int compareTo(StationIdentifier other) {
		if (other == null) {
			throw new NullPointerException("other");
		}
		return this.value.compareTo(other.value);
	}

	/**
	 * Implementation of the inherited <code>hashCode</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code return == this.value.hashCode()}
	 * </pre>
	 *
	 * @return	the result produced by this operation.
	 */
	@Override
	public int hashCode() {
		return this.value.hashCode();
	}

	/**
	 * Implementation of the inherited <code>equals</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code return == (obj instanceof StationIdentifier && this.value.equals(((StationIdentifier) obj).value))}
	 * </pre>
	 *
	 * @param obj	the obj used by this operation.
	 * @return	the result produced by this operation.
	 */
	@Override
	public boolean equals(Object obj) {
		return obj instanceof StationIdentifier
				&& this.value.equals(((StationIdentifier) obj).value);
	}

	/**
	 * Implementation of the inherited <code>toString</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code return == this.value}
	 * </pre>
	 *
	 * @return	the result produced by this operation.
	 */
	@Override
	public String toString() {
		return this.value;
	}
}

package fr.sorbonne_u.cps.meteo.system;

import java.io.Serializable;

/** Immutable identifier for a weather office. */
public final class OfficeIdentifier implements Serializable, Comparable<OfficeIdentifier> {
	/**
	 * Attribute storing the serial version uid associated with this instance.
	 */
	private static final long serialVersionUID = 1L;

	/**
	 * Attribute storing the value associated with this instance.
	 */
	private final String value;

	/**
	 * Create an instance of <code>OfficeIdentifier</code>.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param value	the value used by this operation.
	 */
	public OfficeIdentifier(String value) {
		if (value == null || value.trim().isEmpty()) {
			throw new IllegalArgumentException("office identifier must be non empty");
		}
		this.value = value.trim();
	}

	/**
	 * Return the of value computed by this operation.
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
	public static OfficeIdentifier of(String value) {
		return new OfficeIdentifier(value);
	}

	/**
	 * Return the value value computed by this operation.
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
	public String value() {
		return this.value;
	}

	/**
	 * Implementation of the inherited <code>compareTo</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param other	the other used by this operation.
	 * @return	the result produced by this operation.
	 */
	@Override
	public int compareTo(OfficeIdentifier other) {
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
	 * post	{@code true}	// no postcondition.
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
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param obj	the obj used by this operation.
	 * @return	the result produced by this operation.
	 */
	@Override
	public boolean equals(Object obj) {
		return obj instanceof OfficeIdentifier
				&& this.value.equals(((OfficeIdentifier) obj).value);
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
		return this.value;
	}
}

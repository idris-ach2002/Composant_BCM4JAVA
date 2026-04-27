package fr.sorbonne_u.cps.meteo.system;

import java.io.Serializable;

/** Immutable identifier for a weather office. */
public final class OfficeIdentifier implements Serializable, Comparable<OfficeIdentifier> {
	private static final long serialVersionUID = 1L;

	private final String value;

	private OfficeIdentifier(String value) {
		if (value == null || value.trim().isEmpty()) {
			throw new IllegalArgumentException("office identifier must be non empty");
		}
		this.value = value.trim();
	}

	public static OfficeIdentifier of(String value) {
		return new OfficeIdentifier(value);
	}

	public String value() {
		return this.value;
	}

	@Override
	public int compareTo(OfficeIdentifier other) {
		if (other == null) {
			throw new NullPointerException("other");
		}
		return this.value.compareTo(other.value);
	}

	@Override
	public int hashCode() {
		return this.value.hashCode();
	}

	@Override
	public boolean equals(Object obj) {
		return obj instanceof OfficeIdentifier
				&& this.value.equals(((OfficeIdentifier) obj).value);
	}

	@Override
	public String toString() {
		return this.value;
	}
}

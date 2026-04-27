package fr.sorbonne_u.cps.meteo.system;

import java.io.Serializable;

/** Immutable identifier for a meteo station. */
public final class StationIdentifier implements Serializable, Comparable<StationIdentifier> {
	private static final long serialVersionUID = 1L;

	private final String value;

	private StationIdentifier(String value) {
		if (value == null || value.trim().isEmpty()) {
			throw new IllegalArgumentException("station identifier must be non empty");
		}
		this.value = value.trim();
	}

	public static StationIdentifier of(String value) {
		return new StationIdentifier(value);
	}

	public String value() {
		return this.value;
	}

	@Override
	public int compareTo(StationIdentifier other) {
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
		return obj instanceof StationIdentifier
				&& this.value.equals(((StationIdentifier) obj).value);
	}

	@Override
	public String toString() {
		return this.value;
	}
}

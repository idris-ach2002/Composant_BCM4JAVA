package fr.sorbonne_u.cps.meteo.system;

import java.util.ArrayList;

import fr.sorbonne_u.cps.meteo.interfaces.PositionI;
import fr.sorbonne_u.cps.meteo.interfaces.RegionI;

public class Region implements RegionI {

	private static final long serialVersionUID = 1L;
	private ArrayList<PositionI> positions;
	
	/* TODO : Je suis vraiment pas sûr de comment on accède au x et y vu
	 * que ce n'est pas dans l'interface...
	 */
	@Override
	public boolean in(PositionI p) {
		for (PositionI pos : positions) {
			if (pos.equals(p)) {
				return true;
			}
		}
		return false;
	}

}

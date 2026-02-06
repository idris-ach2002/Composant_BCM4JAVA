package fr.sorbonne_u.cps.meteo.composants.deployment;

import fr.sorbonne_u.components.AbstractComponent;
import fr.sorbonne_u.cps.meteo.composants.eolienne.Eolienne;
import fr.sorbonne_u.cps.meteo.composants.meteo_station.MeteoStation;
import fr.sorbonne_u.cps.meteo.composants.office.MeteoOffice;

public class CVM extends fr.sorbonne_u.components.cvm.AbstractCVM {
	private static final int NB_METEO_STATION = 2;

	public CVM() throws Exception {
		super();
	}

	@Override
	public void deploy() throws Exception {
		String uri = AbstractComponent.createComponent(Eolienne.class.getCanonicalName(), new Object[] {0,0});
		assert this.isDeployedComponent(uri);
		for (int i = 0; i < NB_METEO_STATION; i++) {
			uri = AbstractComponent.createComponent(MeteoStation.class.getCanonicalName(), new Object[] {i + 1,0});
			assert this.isDeployedComponent(uri);
		}
		uri = AbstractComponent.createComponent(MeteoOffice.class.getCanonicalName(), new Object[] {1,0});
		assert this.isDeployedComponent(uri);
		super.deploy();
	}

	public static void main(String[] args) {
		try {
			CVM c = new CVM();
			c.startStandardLifeCycle(1000L);
			Thread.sleep(2000L);
			System.exit(0);
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
	}

}

package fr.sorbonne_u.cps.meteo.composants;

import fr.sorbonne_u.components.AbstractComponent;
import fr.sorbonne_u.cps.meteo.interfaces.PositionI;

public class Eolienne extends AbstractComponent implements PositionI {
	private static final long serialVersionUID = 1L;
	public static final String STANDARD_INBOUND_PORT_URI = "eolienne-in-port-uri";
	public static final int	NB_THREADS = 1;
	protected final EolienneInboundPort inPort;
	
	private int x;
	private int y;
	
	protected Eolienne() throws Exception {
		super(NB_THREADS, 0);
		this.inPort = new EolienneInboundPort(STANDARD_INBOUND_PORT_URI, this);
	}

	@Override
	public boolean equals(PositionI p) {
		/*******  TODO  **********/
		// placeholder To update later 
		return true;
	}
	
}

package fr.sorbonne_u.cps.meteo.composants.eolienne;

import java.io.Serializable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;

import fr.sorbonne_u.components.interfaces.OfferedCI;
import fr.sorbonne_u.components.interfaces.RequiredCI;
import fr.sorbonne_u.cps.meteo.interfaces.WindDataI;

public interface EolienneCI extends OfferedCI, RequiredCI {
	public WindDataI getData(Serializable data) throws RejectedExecutionException, AssertionError, InterruptedException, ExecutionException, Exception;
}

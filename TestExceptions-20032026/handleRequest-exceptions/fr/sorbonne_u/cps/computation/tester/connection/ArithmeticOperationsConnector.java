package fr.sorbonne_u.cps.computation.tester.connection;

// Copyright Jacques Malenfant, Sorbonne Universite.
// Jacques.Malenfant@lip6.fr
//
// This software is a computer program whose purpose is to provide a
// basic component programming model to program with components
// distributed applications in the Java programming language.
//
// This software is governed by the CeCILL-C license under French law and
// abiding by the rules of distribution of free software.  You can use,
// modify and/ or redistribute the software under the terms of the
// CeCILL-C license as circulated by CEA, CNRS and INRIA at the following
// URL "http://www.cecill.info".
//
// As a counterpart to the access to the source code and  rights to copy,
// modify and redistribute granted by the license, users are provided only
// with a limited warranty  and the software's author,  the holder of the
// economic rights,  and the successive licensors  have only  limited
// liability. 
//
// In this respect, the user's attention is drawn to the risks associated
// with loading,  using,  modifying and/or developing or reproducing the
// software by the user in light of its specific status of free software,
// that may mean  that it is complicated to manipulate,  and  that  also
// therefore means  that it is reserved for developers  and  experienced
// professionals having in-depth computer knowledge. Users are therefore
// encouraged to load and test the software's suitability as regards their
// requirements in conditions enabling the security of their systems and/or 
// data to be ensured and,  more generally, to use and operate it in the 
// same conditions as regards security. 
//
// The fact that you are presently reading this means that you have had
// knowledge of the CeCILL-C license and that you accept its terms.

import java.rmi.RemoteException;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import fr.sorbonne_u.components.connectors.AbstractConnector;
import fr.sorbonne_u.cps.computation.calc.exceptions.NegativeResultException;
import fr.sorbonne_u.cps.computation.calc.interfaces.CalculatorServicesCI;
import fr.sorbonne_u.cps.computation.tester.exceptions.DivideBy0Exception;
import fr.sorbonne_u.cps.computation.tester.interfaces.ArithmeticOperationsServicesCI;

// -----------------------------------------------------------------------------
/**
 * The class <code>ArithmeticOperationsConnector</code> implements a connector
 * that implements the required component interface
 * {@code ArithmeticOperationsServicesCI} and uses the offered component
 * interface {@code CalculatorServicesCI} to call the server-side.
 *
 * <p><strong>Description</strong></p>
 * 
 * <p><strong>Implementation Invariants</strong></p>
 * 
 * <pre>
 * invariant	{@code true}	// no more invariant
 * </pre>
 * 
 * <p><strong>Invariants</strong></p>
 * 
 * <pre>
 * invariant	{@code true}	// no more invariant
 * </pre>
 * 
 * <p>Created on : 2026-03-22</p>
 * 
 * @author	<a href="mailto:Jacques.Malenfant@lip6.fr">Jacques Malenfant</a>
 */
// -----------------------------------------------------------------------------
public class		ArithmeticOperationsConnector
extends		AbstractConnector
implements	ArithmeticOperationsServicesCI
{
	// -------------------------------------------------------------------------
	// Methods
	// -------------------------------------------------------------------------

	/**
	 * @see fr.sorbonne_u.cps.computation.tester.interfaces.ArithmeticOperationsServicesCI#adding(double, double)
	 */
	@Override
	public double	adding(double a, double b)
	throws	AssertionError,				// reminder (error), from service or handleRequest
			RemoteException,			// mandatory, from RMI
			NullPointerException,		// reminder (run time), from handleRequest
			RejectedExecutionException,	// reminder (run time), from handleRequest
			CancellationException,		// reminder (run time), from handleRequest
			InterruptedException,		// mandatory, from handleRequest
			ExecutionException			// mandatory, from handleRequest
	{
		return ((CalculatorServicesCI)this.offering).add(a, b);
	}

	/**
	 * @see fr.sorbonne_u.cps.computation.tester.interfaces.ArithmeticOperationsServicesCI#subtracting(double, double)
	 */
	@Override
	public double	subtracting(double a, double b)
	throws	NegativeResultException,	// mandatory, from service
			AssertionError,				// reminder (error), from service or handleRequest
			RemoteException,			// mandatory, from RMI
			NullPointerException,		// reminder (run time), from handleRequest
			RejectedExecutionException,	// reminder (run time), from handleRequest
			CancellationException,		// reminder (run time), from handleRequest
			InterruptedException,		// mandatory, from handleRequest
			ExecutionException			// mandatory, from handleRequest
	{
		return ((CalculatorServicesCI)this.offering).subtract(a, b);
	}

	/**
	 * @see fr.sorbonne_u.cps.computation.tester.interfaces.ArithmeticOperationsServicesCI#multiplying(double, double)
	 */
	@Override
	public double	multiplying(double a, double b)
	throws	AssertionError,				// reminder (error), from service or handleRequest
			RemoteException,			// mandatory, from RMI
			NullPointerException,		// reminder (run time), from handleRequest
			RejectedExecutionException,	// reminder (run time), from handleRequest
			CancellationException,		// reminder (run time), from handleRequest
			InterruptedException,		// mandatory, from handleRequest
			ExecutionException			// mandatory, from handleRequest
	{
		return ((CalculatorServicesCI)this.offering).multiply(a, b);
	}

	/**
	 * @see fr.sorbonne_u.cps.computation.tester.interfaces.ArithmeticOperationsServicesCI#dividing(double, double)
	 */
	@Override
	public double dividing(double a, double b)
	throws	DivideBy0Exception,			// mandatory, from service
			AssertionError,				// reminder (error), from service or handleRequest
			RemoteException,			// mandatory, from RMI
			NullPointerException,		// reminder (run time), from handleRequest
			RejectedExecutionException,	// reminder (run time), from handleRequest
			CancellationException,		// reminder (run time), from handleRequest
			InterruptedException,		// mandatory, from handleRequest
			ExecutionException			// mandatory, from handleRequest
	{
		try {
			return ((CalculatorServicesCI)this.offering).divide(a, b);
		} catch(IllegalArgumentException e) {
			throw new DivideBy0Exception(e.getMessage());
		}
	}
}
// -----------------------------------------------------------------------------

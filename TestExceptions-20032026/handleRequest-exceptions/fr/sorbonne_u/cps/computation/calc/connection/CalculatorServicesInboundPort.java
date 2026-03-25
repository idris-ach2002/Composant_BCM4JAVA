package fr.sorbonne_u.cps.computation.calc.connection;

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

import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import fr.sorbonne_u.components.AbstractComponent;
import fr.sorbonne_u.components.ComponentI;
import fr.sorbonne_u.components.ports.AbstractInboundPort;
import fr.sorbonne_u.cps.computation.calc.Calculator;
import fr.sorbonne_u.cps.computation.calc.exceptions.NegativeResultException;
import fr.sorbonne_u.cps.computation.calc.interfaces.CalculatorServicesCI;

// -----------------------------------------------------------------------------
/**
 * The class <code>CalculatorServicesInboundPort</code> implements an inbound
 * port offering the component interface {@code CalculatorServicesCI}.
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
 * <p>Created on : 2026-03-23</p>
 * 
 * @author	<a href="mailto:Jacques.Malenfant@lip6.fr">Jacques Malenfant</a>
 */
// -----------------------------------------------------------------------------
public class		CalculatorServicesInboundPort
extends		AbstractInboundPort
implements	CalculatorServicesCI
{
	// -------------------------------------------------------------------------
	// Constants and variables
	// -------------------------------------------------------------------------

	private static final long serialVersionUID = 1L;

	// -------------------------------------------------------------------------
	// Constructors
	// -------------------------------------------------------------------------

	public			CalculatorServicesInboundPort(ComponentI owner)
	throws Exception
	{
		super(CalculatorServicesCI.class, owner);
		assert owner instanceof Calculator;
	}

	public			CalculatorServicesInboundPort(String uri, ComponentI owner)
	throws Exception
	{
		super(uri, CalculatorServicesCI.class, owner);
		assert owner instanceof Calculator;
	}

	// -------------------------------------------------------------------------
	// Methods
	// -------------------------------------------------------------------------

	/**
	 * @see fr.sorbonne_u.cps.computation.calc.interfaces.CalculatorServicesCI#add(double, double)
	 */
	@Override
	public double	add(double x, double y)
	throws	AssertionError,				// reminder (error), from service or handleRequest
			NullPointerException,		// reminder (run time), from handleRequest
			RejectedExecutionException,	// reminder (run time), from handleRequest
			CancellationException,		// reminder (run time), from handleRequest
			InterruptedException,		// mandatory, from handleRequest
			ExecutionException			// mandatory, from handleRequest
			// no need to add RemoteException as it can't be thrown here
	{
		// TODO: change getOwner not to throw Exception
		ComponentI myOwner = null;
		try {
			myOwner = this.getOwner();
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
		try	{
			return myOwner.handleRequest(
					new AbstractComponent.AbstractService<Double>() {
						@Override
						public Double	call() throws AssertionError
						{
							return ((Calculator)this.getServiceOwner())
										.additionService(x, y);
						}
					});
		} catch(ExecutionException e) {
			Throwable t = e.getCause();
			if (t instanceof AssertionError) {
				throw (AssertionError)t;
			} else {
				throw e;
			}
		}
	}

	/**
	 * @see fr.sorbonne_u.cps.computation.calc.interfaces.CalculatorServicesCI#subtract(double, double)
	 */
	@Override
	public double	subtract(double x, double y)
	throws	NegativeResultException,	// mandatory, from service
			AssertionError,				// reminder (error), from service or handleRequest
			NullPointerException,		// reminder (run time), from handleRequest
			RejectedExecutionException,	// reminder (run time), from handleRequest
			CancellationException,		// reminder (run time), from handleRequest
			InterruptedException,		// mandatory, from handleRequest
			ExecutionException			// mandatory, from handleRequest
			// no need to add RemoteException as it can't be thrown here
	{
		// TODO: change getOwner not to throw Exception
		ComponentI myOwner = null;
		try {
			myOwner = this.getOwner();
		} catch (Exception e) {
			throw new ExecutionException(e);
		}
		try {
			return myOwner.handleRequest(
					new AbstractComponent.AbstractService<Double>() {
						@Override
						public Double	call()
						throws	AssertionError, NegativeResultException
						{
							return ((Calculator)this.getServiceOwner()).
										subtractionService(x, y);
						}
					});
		} catch(ExecutionException e) {
			Throwable t = e.getCause();
			if (t instanceof NegativeResultException) {
				throw (NegativeResultException)t;
			} if (t instanceof AssertionError) {
				throw (AssertionError)t;
			} else {
				throw e;
			}
		}
	}

	/**
	 * @see fr.sorbonne_u.cps.computation.calc.interfaces.CalculatorServicesCI#multiply(double, double)
	 */
	@Override
	public double	multiply(double x, double y)
	throws	AssertionError,				// reminder (error), from service or handleRequest
			NullPointerException,		// reminder (run time), from handleRequest
			RejectedExecutionException,	// reminder (run time), from handleRequest
			CancellationException,		// reminder (run time), from handleRequest
			InterruptedException,		// mandatory, from handleRequest
			ExecutionException			// mandatory, from handleRequest
			// no need to add RemoteException as it can't be thrown here
	{
		// TODO: change getOwner not to throw Exception
		ComponentI myOwner = null;
		try {
			myOwner = this.getOwner();
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
		try	{
			return myOwner.handleRequest(
					new AbstractComponent.AbstractService<Double>() {
						@Override
						public Double	call() throws AssertionError
						{
							return ((Calculator)this.getServiceOwner())
										.multiplicationService(x, y);
						}
					});
		} catch(ExecutionException e) {
			Throwable t = e.getCause();
			if (t instanceof AssertionError) {
				throw (AssertionError)t;
			} else {
				throw e;
			}
		}
	}

	/**
	 * @see fr.sorbonne_u.cps.computation.calc.interfaces.CalculatorServicesCI#divide(double, double)
	 */
	@Override
	public double	divide(double x, double y)
	throws	IllegalArgumentException,	// reminder (run time), from service
			AssertionError,				// reminder (error), from service or handleRequest
			NullPointerException,		// reminder (run time), from handleRequest
			RejectedExecutionException,	// reminder (run time), from handleRequest
			CancellationException,		// reminder (run time), from handleRequest
			InterruptedException,		// mandatory, from handleRequest
			ExecutionException			// mandatory, from handleRequest
			// no need to add RemoteException as it can't be thrown here
	{
		// TODO: change getOwner not to throw Exception
		ComponentI myOwner = null;
		try {
			myOwner = this.getOwner();
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
		try {
			return myOwner.handleRequest(
					new AbstractComponent.AbstractService<Double>() {
						@Override
						public Double	call()
						throws AssertionError, IllegalArgumentException
						{
							return ((Calculator)this.getServiceOwner())
										.divisionService(x, y);
						}
					});
		} catch(ExecutionException e) {
			Throwable t = e.getCause();
			if (t instanceof IllegalArgumentException) {
				throw (IllegalArgumentException)t;
			} if (t instanceof AssertionError) {
				throw (AssertionError)t;
			} else {
				throw e;
			}
		}
	}
}
// -----------------------------------------------------------------------------

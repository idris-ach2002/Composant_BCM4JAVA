package fr.sorbonne_u.cps.meteo.system;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;

import fr.sorbonne_u.cps.meteo.interfaces.PositionI;
import fr.sorbonne_u.cps.meteo.interfaces.RegionI;

public class Region implements RegionI, Serializable {

    private static final long serialVersionUID = 1L;
    private final List<PositionI> positions;

    public Region() {
        this.positions = new ArrayList<>();
    }

    public Region(List<PositionI> initialPositions) {
        this.positions = new ArrayList<>(initialPositions);
    }

    public void addPosition(PositionI p) {
        if (!positions.contains(p)) {
            positions.add(p);
        }
    }

    public List<PositionI> getPositions() {
        return new ArrayList<>(positions);
    }

    @Override
    public boolean in(PositionI p) {
        int n = positions.size();
        if (n < 3) return false; // pas de polygone

        boolean positive = false;
        boolean negative = false;

        int px = ((Position) p).getX();
        int py = ((Position) p).getY();

        for (int i = 0; i < n; i++) {
            PositionI a = positions.get(i);
            PositionI b = positions.get((i + 1) % n);

            int ax = ((Position) a).getX();
            int ay = ((Position) a).getY();
            int bx = ((Position) b).getX();
            int by = ((Position) b).getY();

            int cross = (bx - ax) * (py - ay) - (by - ay) * (px - ax);
            if (cross > 0) positive = true;
            else if (cross < 0) negative = true;

            if (positive && negative) return false; // signe mixte donc à l'extérieur
        }
        return true;
    }
}
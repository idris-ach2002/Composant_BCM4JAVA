#!/bin/bash

if [ $# -lt 2 ]; then
    echo "Usage: $0 <nombre_de_terminaux> <commande1> [commande2] [commande3] ..."
    exit 1
fi

NB_TERMINAUX="$1"
shift
COMMANDES=("$@")

if ! [[ "$NB_TERMINAUX" =~ ^[0-9]+$ ]]; then
    echo "Erreur : le premier argument doit être un nombre"
    exit 1
fi

detect_terminal() {
    if command -v gnome-terminal >/dev/null 2>&1; then
        echo "gnome-terminal"
    elif command -v xfce4-terminal >/dev/null 2>&1; then
        echo "xfce4-terminal"
    elif command -v mate-terminal >/dev/null 2>&1; then
        echo "mate-terminal"
    elif command -v konsole >/dev/null 2>&1; then
        echo "konsole"
    elif command -v xterm >/dev/null 2>&1; then
        echo "xterm"
    else
        echo ""
    fi
}

TERMINAL="$(detect_terminal)"

if [ -z "$TERMINAL" ]; then
    echo "Erreur : aucun terminal compatible trouvé"
    exit 1
fi

create_wrapper_script() {
    local index="$1"
    local cmd="$2"
    local wrapper="/tmp/createTasks_${USER}_${index}_$$.sh"

    cat > "$wrapper" <<EOF
#!/bin/bash
echo "Terminal $index"
echo "Commande : $cmd"
echo
$cmd
rc=\$?
echo
echo "Code retour : \$rc"
echo "Appuyez sur Entrée pour fermer..."
read
EOF

    chmod +x "$wrapper"
    echo "$wrapper"
}

open_terminal() {
    local wrapper="$1"
    local index="$2"

    case "$TERMINAL" in
        gnome-terminal)
            gnome-terminal -- bash "$wrapper" &
            ;;
        xfce4-terminal)
            xfce4-terminal --title="Terminal $index" --command="bash $wrapper" &
            ;;
        mate-terminal)
            mate-terminal --title="Terminal $index" -- bash "$wrapper" &
            ;;
        konsole)
            konsole --new-tab -p tabtitle="Terminal $index" -e bash "$wrapper" &
            ;;
        xterm)
            xterm -T "Terminal $index" -e bash "$wrapper" &
            ;;
    esac
}

for ((i=1; i<=NB_TERMINAUX; i++)); do
    if [ $i -le ${#COMMANDES[@]} ]; then
        cmd="${COMMANDES[$((i-1))]}"
    else
        cmd="bash"
    fi

    wrapper="$(create_wrapper_script "$i" "$cmd")"
    open_terminal "$wrapper" "$i"

    if [ $i -lt $NB_TERMINAUX ]; then
        sleep 1
    fi
done

echo "Tous les terminaux ont été lancés."
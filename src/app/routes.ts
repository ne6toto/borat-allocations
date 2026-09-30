import { Routes } from "@angular/router";
import { BreakoutRooms } from "./breakout-rooms/breakout-rooms";
import { Parse } from "./parse/parse";

const routeConfig: Routes = [
    {
        path: '',
        component: BreakoutRooms,
        title: "Allocations",
    },
    {
        path: 'parse/:id',
        component: Parse,
        title: "Parse allocation"
    },
];

export default routeConfig;
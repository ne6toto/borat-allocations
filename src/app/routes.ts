import { Routes } from "@angular/router";
import { BreakoutRooms } from "./breakout-rooms/breakout-rooms";
import { Parse } from "./parse/parse";
import { InfoBox } from "./info-box/info-box";
import { About } from "./about/about";

const routeConfig: Routes = [
    {
        path: '',
        component: InfoBox,
        title: "Welcome to Borat",
    },
    {
        path: 'search',
        component: BreakoutRooms,
        title: "Search allocations",
    },
    {
        path: 'parse/:id',
        component: Parse,
        title: "Parse allocation"
    },
    {
        path: 'about',
        component: About,
        title: "About",
    },
];

export default routeConfig;
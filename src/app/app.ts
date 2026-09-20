import { Component, signal } from '@angular/core';
import { RouterOutlet } from '@angular/router';
import { BreakoutRooms  } from './breakout-rooms/breakout-rooms';

@Component({
  selector: 'app-root',
  imports: [RouterOutlet, BreakoutRooms],
  templateUrl: './app.html',
  styleUrl: './app.scss'
})
export class App {
  protected readonly title = signal('Borat');
}

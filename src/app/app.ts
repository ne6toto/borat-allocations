import { Component, signal, ChangeDetectionStrategy } from '@angular/core';
import { RouterLink, RouterOutlet } from '@angular/router';
import { BoratFooter } from './borat-footer/borat-footer';
import { Navigation } from './navigation/navigation';
// import { FooterComponent } from '@coreui/angular';

@Component({
  selector: 'app-root',
  imports: [RouterOutlet, RouterLink, BoratFooter, Navigation],
  templateUrl: './app.html',
  changeDetection: ChangeDetectionStrategy.Eager,
  styleUrl: './app.scss'
})
export class App {
  protected readonly title = signal('Borat');
}

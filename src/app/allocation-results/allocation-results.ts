import { Component, input, ChangeDetectionStrategy, signal, output } from '@angular/core';
import { Allocation } from '../allocation';
import { MatExpansionModule } from '@angular/material/expansion';
import { MatListModule } from '@angular/material/list';
import { NiceDisplayImpurePipe } from '../nice-display-impure.pipe';
import { MatButtonModule } from '@angular/material/button';
import { RouterLink, RouterOutlet } from '@angular/router';
import { MatCardModule } from '@angular/material/card';


@Component({
  selector: 'app-allocation-results',
  imports: [MatExpansionModule, MatListModule, MatButtonModule, MatCardModule, NiceDisplayImpurePipe, RouterLink],
  templateUrl: './allocation-results.html',
  changeDetection: ChangeDetectionStrategy.Eager,
  providers: [NiceDisplayImpurePipe],
  styleUrl: './allocation-results.scss'
})
export class AllocationResults {

  allocationList = input.required<Allocation[]>();
  numberOfParticipants = input.required<number>();
  searchCleared = output<void>();
  
  // Step functions control the accordion
  step = signal(-1);

  setStep(index: number) {
    this.step.set(index);
  }

  nextStep() {
    this.step.update(i => i + 1);
  }

  prevStep() {
    this.step.update(i => i - 1);
  }

  onClearSearch() {
    this.searchCleared.emit();
  }
}
